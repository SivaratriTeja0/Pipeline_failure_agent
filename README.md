# Universal Pipeline Failure Triage & Human-Approved Self-Healing Agent

> The V1 agent monitors Airflow pipeline failures, investigates them using evidence from logs, execution history, state and other available sources, determines the root cause and rerun safety, and proposes a remediation. An authenticated engineer must explicitly approve the exact remediation plan before the system can execute it. The agent then performs the approved Airflow recovery, verifies the result, and either resolves the incident or escalates it for further investigation. It does not blindly retry pipelines, and it does not let an LLM directly control production: it investigates first, proves what it can, gets human approval for the exact action, re-checks live state, executes within policy, and verifies the outcome.

Evidence-driven · human-controlled · security-conscious · auditable · deterministic where safety matters · LLM-assisted, not LLM-controlled.

**Status (honest):** V1 MVP. Everything below runs in **DEMO MODE** against an in-process **FAKE AIRFLOW (DEMO)** with a scripted **MOCK LLM**. The Airflow read and action clients have been run end to end against **local, throwaway** Airflow 2.10.5 and 3.3.2 instances, with the hero reaching Healthy on both ([Validating against a real Airflow](#validating-against-a-real-airflow)). They have never been run against a shared or production Airflow. `AnthropicProvider` and `OpenAIProvider` have been tested only against stub clients.

---

## Contents
- **Introduction:** [Problem](#problem) · [Architecture](#architecture)
- **How investigation works:** [Why adapters](#why-adapters) · [Capability discovery](#capability-discovery) · [Evidence model and provenance](#evidence-model-and-provenance) · [Failure taxonomy](#failure-taxonomy) · [Hypothesis loop](#hypothesis-loop) · [State abstraction](#state-abstraction) · [Rerun safety](#rerun-safety)
- **How healing works:** [Remediation classes](#remediation-classes-and-eligibility) · [Action selection](#deterministic-action-selection) · [Recovery scope](#recovery-scope) · [Remediation confidence](#remediation-confidence) · [Approval](#approval-workflow-and-auth-providers) · [Policy and live re-validation](#policy-and-live-re-validation) · [Executor](#executor-write-ahead-and-idempotency) · [Verification](#verification-and-its-limits-state-only) · [Re-investigation](#re-investigation-and-cycle-limit) · [Kill switches](#kill-switches-and-modes)
- **Security and Airflow setup:** [Security model](#security-model) · [Airflow least-privilege roles](#airflow-least-privilege-roles) · [Validating against a real Airflow](#validating-against-a-real-airflow) · [Generic onboarding](#generic-platform-onboarding)
- **Using it:** [Guided fix for Ravi](#guided-fix-for-ravi) · [API](#api) · [UI](#ui) · [Demos (hero step by step)](#demos) · [Evaluation](#evaluation)
- **Setup:** [Installation](#installation) · [Environment variables](#environment-variables) · [Running locally](#running-locally) · [Running tests](#running-tests) · [Deployment model](#deployment-model) · [Who does what](#who-does-what) · [Hosting it](#hosting-it) · [Data lifecycle](#data-lifecycle) · [Database schema versions](#database-schema-versions)
- **Extending and status:** [Adding a new platform](#adding-a-new-platform) · [Limitations](#limitations) · [Roadmap](#roadmap)

---

## Problem

When a pipeline fails at 3 a.m., the usual responses are both bad:
- **A blind retry.** It may double-write a non-idempotent load, run against a schema that is still broken, or collide with a run that is still active.
- **A human digging through logs.** This is slow, and when the answer turns out to be "it was transient, retry it", the recovery is often clicked through without checking whether a retry is safe.

The task is to establish:
- what actually failed, separating the primary failure from its downstream symptoms;
- why it failed, backed by evidence and not a guess;
- whether a rerun is safe, given how the task writes and what state it keeps;
- whether the cause has cleared.

Only then should a human approve the *exact* recovery. The system must also check that the world hasn't changed before acting, and verify the result afterwards.

## Architecture

### Investigation vs healing: the trust boundary

The AI may investigate autonomously. It may **not** execute remediation without explicit human approval. The LLM can create *data describing* an action; it never has the *capability* to perform one.

```mermaid
flowchart TB
    subgraph INV["Investigation side: core/ agent/ tools/ security/ (NO mutation capability)"]
        A[Airflow failure<br/>webhook / poller / API] --> B[AirflowAdapter<br/>GET-only read client]
        B --> C[Evidence + provenance<br/>freshness · secrets/PII masking · injection scan]
        C --> D[Deterministic pre-classifier]
        D --> E[LLM investigation loop<br/>read-only allowlist, ≤5 calls/cycle]
        E --> F[Deterministic verdicts<br/>rerun safety · confidence · class · remediation confidence]
        F --> G[Deterministic action selector]
        G --> H[[RemediationPlan<br/>DATA ONLY, plan_hash]]
    end
    H --> I
    subgraph HEAL["Healing boundary: actions/ (approval-gated)"]
        I[actions/approval<br/>authenticated HUMAN, exact plan hash] --> J[actions/policy<br/>deterministic L6 checks]
        J --> K[actions/revalidation<br/>live-state re-check, read-only]
        K --> L[actions/executor<br/>write-ahead · compare-and-set · single use]
        L --> M[AirflowActionClient<br/>the ONLY mutating client]
    end
    M --> N[(Airflow)]
    N --> O[actions/verification<br/>state polling] --> P{VERIFIED?}
    P -- yes --> Q[RESOLVED]
    P -- RECOVERY_FAILED --> R[re-investigate ≤ MAX_HEALING_CYCLES] --> E
    P -- INCONCLUSIVE --> S[ESCALATED]
    I -. reject / expire / cancel .-> T[STOP: never executed]
    J -. any doubt .-> U[BLOCKED]
    K -. any change .-> U
```

Import boundaries are enforced by AST tests in `tests/architecture/`:
- `core/`, `agent/`, `tools/` and `security/` never import `actions/`, platform adapters or platform SDKs.
- Only `actions/airflow_actions.py` speaks Airflow HTTP among the actions modules.
- Only `api/` imports `actions.executor`.
- `AirflowActionClient` is constructed only inside `actions/`.
- The UI is a pure HTTP client.
- `core` contains no `platform == "airflow"` branch.

### End-to-end flow and the incident lifecycle

```mermaid
stateDiagram-v2
    [*] --> DETECTED
    DETECTED --> INVESTIGATING
    INVESTIGATING --> DIAGNOSED
    DIAGNOSED --> PLAN_PROPOSED
    DIAGNOSED --> NO_ACTION_REQUIRED
    DIAGNOSED --> MANUAL_FIX_REQUIRED
    DIAGNOSED --> BLOCKED
    PLAN_PROPOSED --> AWAITING_APPROVAL
    AWAITING_APPROVAL --> APPROVED
    AWAITING_APPROVAL --> REJECTED
    AWAITING_APPROVAL --> EXPIRED
    AWAITING_APPROVAL --> CANCELLED
    AWAITING_APPROVAL --> PLAN_PROPOSED: plan edited (approvals void)
    APPROVED --> POLICY_VALIDATING
    POLICY_VALIDATING --> REVALIDATING
    POLICY_VALIDATING --> BLOCKED
    REVALIDATING --> EXECUTING
    REVALIDATING --> BLOCKED
    EXECUTING --> VERIFYING
    EXECUTING --> EXECUTION_UNCERTAIN
    EXECUTION_UNCERTAIN --> RECONCILING
    RECONCILING --> VERIFYING
    RECONCILING --> ESCALATED
    VERIFYING --> RESOLVED
    VERIFYING --> RE_INVESTIGATING
    VERIFYING --> ESCALATED
    RE_INVESTIGATING --> DIAGNOSED
    MANUAL_FIX_REQUIRED --> AWAITING_FIX_CONFIRMATION: engineer attests fix
    AWAITING_FIX_CONFIRMATION --> RE_INVESTIGATING
```

The transition table in `core/remediation/state_machine.py` is the single authority: illegal transitions raise, and every transition writes a hash-chained audit event. REJECTED, EXPIRED, CANCELLED and BLOCKED are terminal for their plan and never lead to execution.

### Project layout

| Path | Contents |
|---|---|
| `core/` | Models, evidence, taxonomy, reasoning, safety, remediation logic and the adapter registry. Data and logic only. |
| `adapters/` | `base/` holds the interfaces; `airflow/` is the GET-only read side; `generic/` is manual evidence. |
| `tools/` | The 17 read-only investigation tools plus their registry. |
| `security/` | SQL policy, PII, secrets, prompt injection, auth providers. |
| `agent/` | Triage agent, investigation loop, planner (rationale only), prompts, LLM providers. |
| `actions/` | The approval-gated healing boundary: registry, approval, policy, revalidation, executor, verification, `airflow_actions.py`. |
| `api/` | FastAPI routes, webhooks, orchestrator, container, poller, CLI. |
| `database/` | SQLAlchemy models and repository (SQLite or PostgreSQL), plus `transfer.py` to copy one database into another. |
| `notifications/` | Console, Slack and email notifiers. |
| `frontend/` | Streamlit UI (HTTP client only). |
| `evaluation/` | Part R scenario catalog, harness, evaluator. |
| `demo/` | `fake_airflow/` (FAKE AIRFLOW (DEMO)), `scenarios/`, `airflow_callback/`, `live_test/`. |
| `tests/` | `unit/`, `integration/`, `security/`, `architecture/`, `remediation/`, `eval/`, `contract/`. |

## Why adapters

Airflow is the only real integration in V1, but the investigation engine is platform-independent:
- **`PipelineAdapter` (read-only).** It normalizes failures into a universal `PipelineFailureEvent`, declares its read capabilities, and answers read requests. Every read method defaults to `UNAVAILABLE`, so an adapter implements only what its platform supports and nothing is fabricated.
- **`RemediationExecutor` (mutating).** It declares action capabilities and performs a plan's enumerated action. Executors live only in `actions/`. A platform without one, such as Generic or the test-only ExamplePlatform, gets `healing = NOT_APPLICABLE`.

`tests/architecture/test_platform_independence.py` runs the ExamplePlatform fake and asserts that the checksums of `core/` and `agent/` are unchanged, and that neither references it.

## Capability discovery

Read capabilities are declared by the adapter; the LLM's tool allowlist is **tool registry ∩ adapter capabilities**. Action capabilities are declared by the executor. Unsupported tools are recorded as `UNAVAILABLE` and never called.

| Capability | Airflow (V1) | Generic | Notes |
|---|---|---|---|
| run_logs, run_history, configuration, upstream_status, downstream_status | ✅ | run_logs, run_history, configuration (uploaded) | Airflow exposes orchestration metadata only |
| schema, row_counts, data_quality | ❌ | ✅ (uploaded) | |
| lineage, state_tracking, transaction_history, code_changes, infrastructure_events, permissions | ❌ | ❌ | `UNAVAILABLE`; this caps confidence where a rival hypothesis is untestable |
| Actions: retry_failed_task, retry_failed_dag_run | ✅ (with write credentials) | ❌ healing NOT_APPLICABLE | |

`GET /capabilities/{pipeline_id}` shows the matrix for a pipeline.

## Evidence model and provenance

Every `EvidenceItem` carries its id, category, source, platform, timestamp, `execution_id`, attempt, value, raw and normalized signal, reliability, sensitivity, a `temporal_label` (`CURRENT | HISTORICAL | STALE | MISMATCHED`), and **provenance** `{adapter, capability, tool, source, collected_at, investigation_cycle}`.

Ground rules:
- Only collected signals are evidence. LLM output, hypotheses and recommendations never are.
- FACT and INFERENCE claims must cite evidence ids, and the grounding validator blocks a `COMPLETE` report otherwise.
- **Freshness:** STALE, mismatched execution, mismatched attempt and unrelated runs are detected. Mismatched evidence never influences confidence. Earlier attempts and earlier investigation cycles are labeled HISTORICAL.
- **Size limits:** huge logs are reduced to the error region, the stack trace and matching signatures, bounded by `MAX_LOG_BYTES` and `MAX_EVIDENCE_BYTES`, with a reference to the original kept.
- **Masking:** secrets are scrubbed and PII masked (with stable placeholders such as `<EMAIL_1>`) before anything is stored or sent to the LLM.

**Duration of the failed attempt** (`core/evidence/duration.py`). On Airflow, `get_task_state` also compares how long
the failed attempt ran with the same task in the DAG's 7 most recent successful runs. That is at most 8 GETs, and a
run where the task cannot be read is skipped. Code records one reading on the evidence item:

| Reading | When |
|---|---|
| `SENSOR_WAIT` | The task is a sensor (its operator's name ends in `Sensor`): it waited until it gave up |
| `LONGER_THAN_USUAL` | It ran at least 2× the median of recent successes, and at least 60 s longer |
| `USUAL_LENGTH` | It ran about as long as usual |
| `NO_HISTORY` | Fewer than 3 recent successes to compare with |
| `UNREADABLE` | Airflow did not report the attempt's duration |

The reading is evidence the investigator weighs. It never decides a category, rerun safety or a plan. A timeout of a
sensor reads as late upstream data (`UPSTREAM_DEPENDENCY` / `late_arrival`), not as a network failure. Task
heartbeats are not read: neither Airflow 2's nor Airflow 3's REST API reports a heartbeat per task instance, only
scheduler, triggerer and job heartbeats, which describe the system now rather than the failed task then.

**Failing line from the DAG file** (`core/evidence/dag_code.py`, SPEC Part H). When the failed attempt's log has a
Python traceback, the agent reads the file that defines the DAG (one GET for the DAG's details, one for the file, read
account only) and keeps the failing line with 5 lines either side. Only that file can be read: Airflow never serves a
module it imports, and when the failing code is in one the card says so plainly. The file is treated as text (strict
UTF-8, `ast.parse` only, never imported or run); oversize or unparseable files give UNAVAILABLE.

| Airflow | What is read | Label |
|---|---|---|
| 2.x | The file as it is now | "matches the line Python printed", or "differs from the line Python printed: the file may have changed since the failure" (then MISMATCHED, never used for confidence) |
| 3.x | The source Airflow stored for the DAG version the failed task instance records | "source stored for DAG version N", with the warning that Airflow can replace it without a new version, so it may not be the code that failed; always MISMATCHED (Airflow 3 prints no source line to compare, and a live check showed the stored source replaced) |

The excerpt is evidence of type `DAG_CODE_EXCERPT`: MEDIUM at most, never counted toward HIGH confidence, never read as a
log line or traceback, and never part of a plan or its hash. Secrets are scrubbed by code-aware rules (heuristic, so the
model does not see code by default), then PII is masked and the injection scan runs. People see it on the card, the
Evidence Explorer and the downloaded report as inert plain text; the model sees it only with
`SEND_CODE_EXCERPT_TO_LLM=true`, and never when it was flagged. The card says where the error occurred, never what the fix is.

## Failure taxonomy

There are 14 top-level categories:

| Category | Example subcategories |
|---|---|
| SOURCE_SCHEMA_DRIFT | column_missing, column_renamed, type_changed |
| DATA_QUALITY | rule_violation, null_spike, duplicate_keys |
| VOLUME_ANOMALY | row_count_drop, empty_source |
| CODE_LOGIC_BUG | recent_change, unhandled_case |
| INFRASTRUCTURE | node_loss, cluster_terminated, disk_full |
| ORCHESTRATION_STATE | stuck_state, scheduler_issue |
| UPSTREAM_DEPENDENCY | upstream_failed, source_unavailable |
| CONFIGURATION | missing_object, bad_connection_config |
| SECURITY_AUTHORIZATION | permission_denied, expired_credential |
| NETWORK_CONNECTIVITY | connection_refused, dns, timeout_network |
| RESOURCE_QUOTA | memory, quota_exceeded, throttling |
| CONCURRENCY | overlapping_run, lock_contention |
| TRANSIENT_RECOVERED | succeeded_on_retry |
| OTHER_UNKNOWN | (always valid) |

A deterministic **pre-classifier** maps raw text to a normalized signal (for example, "connection reset" becomes `NETWORK_CONNECTIVITY_FAILURE`). It also produces candidate categories and the evidence that would distinguish between them. It never decides the root cause.

Besides the SPEC Part E signals (schema, authorization including 401 and expired credentials, memory, network, timeout, missing object, quota, data quality, upstream, duplicate key) it recognizes import errors, killed processes (exit code -9 / 137, SIGKILL), full disks, TLS and certificate errors, deadlocks and lock waits, an undefined Airflow `conn_id`, a missing Airflow Variable, lost workers and evicted pods, and zombie tasks. Specific signals are read before generic ones: "Lock wait timeout exceeded" is lock contention, not a network timeout. Out-of-memory kills, full disks, import, TLS, connection and Variable errors are always manual fixes; a lost worker or a zombie task can become an approvable rerun only through the usual cause-cleared, rerun-safety and approval gates.

## Hypothesis loop

```mermaid
flowchart LR
    S[signals + sanitized,<br/>delimited evidence] --> H[hypotheses]
    H --> M[missing evidence?]
    M -- yes --> T[pick an allowlisted<br/>read-only tool]
    T --> V[validate: allowlist, args,<br/>dedup, ≤5 calls]
    V --> E[new evidence<br/>labeled + sanitized]
    E --> H
    M -- no / budget spent --> C[conclusion<br/>or UNKNOWN]
```

**Initial collection.** These steps don't count against the budget: logs, run history, task state, pipeline state, plus follow-up collection driven by the pre-classifier.

**The LLM's turns.** The LLM then gets up to **5 investigative tool calls per cycle**. Repeated requests are deduplicated. A tool off the allowlist, an argument trying to target another pipeline, or malformed output is rejected without running. Each step is recorded as **Hypothesis → Tool → Evidence → Decision**. If evidence is insufficient, the root cause is `UNKNOWN`.

**Deterministic overrides.** Code overrides the LLM on rerun safety, confidence (the LLM can only lower it), remediation class and remediation confidence, primary-vs-symptom analysis, transient detection, and every executable field of a plan.

## State abstraction

State is an abstract mechanism: `watermark`, `checkpoint`, `batch_id`, `kafka_offset`, `delta_version`, `cursor`, `transaction_id`, `control_table`, `partition_state`, `job_state`, `none` or `unknown`.

`StateEvidence.status` has five values that are always kept distinct: `NOT_APPLICABLE`, `UNAVAILABLE`, `UNKNOWN`, `AVAILABLE_BUT_UNCHANGED`, `AVAILABLE_AND_CHANGED`. UNAVAILABLE or UNKNOWN is never converted into "unchanged".

**No watermark is assumed.** If the mechanism is unknown and safety can't be proven, rerun safety is `UNKNOWN`.

## Rerun safety

Rerun safety is deterministic; the LLM never decides it. Every rule is evaluated and recorded in `rerun_safety_rule_trace`, and the most conservative result wins: **UNSAFE > UNKNOWN > SAFE_WITH_CONDITIONS > SAFE**.

| Rule | Condition | Outcome |
|---|---|---|
| R1 | COMMITTED and non-idempotent or idempotency unknown | UNSAFE |
| R2 | COMMITTED and idempotent | SAFE_WITH_CONDITIONS |
| R3 | PARTIAL_CONFIRMED and non-idempotent | UNSAFE |
| R4 | PARTIAL_CONFIRMED and idempotent | SAFE_WITH_CONDITIONS |
| R5 | PARTIAL_POSSIBLE: non-idempotent gives UNSAFE; idempotency unknown gives UNKNOWN | as stated |
| R6 | OVERLAP_CONFIRMED: non-idempotent gives UNSAFE, otherwise UNKNOWN | as stated |
| R7 | Concurrency UNKNOWN | caps at SAFE_WITH_CONDITIONS when planning; at execution time it must be resolved, or the plan is BLOCKED |
| R8 | Target write UNKNOWN | UNKNOWN, except with a valid owner idempotency declaration (below): SAFE_WITH_CONDITIONS, with a condition naming the declarer and dates |
| R9 | The applicable state mechanism is UNAVAILABLE or UNKNOWN | UNKNOWN |
| R10 | Mechanism unknown and write safety not otherwise proven | UNKNOWN |
| R11 | DQ gate failed PRE_WRITE and retry supported | SAFE_WITH_CONDITIONS |
| R12 | NONE_CONFIRMED write, idempotent, state unchanged or NOT_APPLICABLE | SAFE |
| R13 | No rule matched | UNKNOWN |

**Where the inputs come from:**
- **Task policy:** the `TaskExecutionPolicy` supplied when the pipeline is registered.
- **Concurrency:** active runs read from Airflow.
- **Target write and failure stage:** Airflow cannot report whether a task wrote to its target. A pipeline may opt in by logging one strict line, `[triage] target_write=none_confirmed failure_stage=pre_write`. It is accepted only from the failed attempt's own CURRENT, HIGH-reliability log. Without it, the target write is UNKNOWN, rule R8 gives UNKNOWN, and the plan is BLOCKED.

For a DAG-run plan, safety is computed for every primary failure and the most conservative result applies.

### Rerun-safety marker (for DAG authors)

A retry is blocked as "safety is not proven" (rule R8) when the failed task's log doesn't say whether it wrote to its target. The Solution card then shows this explanation. To make a task eligible for an approved retry, log one marker line per stage, and only when it is true.

The easiest way is the one-line helper [dag_helpers/triage_marker.py](dag_helpers/triage_marker.py). Copy it into your DAG repository; it uses the standard library only:

```python
from triage_marker import before_first_write, writing

def load(**context):
    before_first_write()          # nothing has been written yet
    rows = extract()              # a failure here is a safe pre-write failure
    with writing():               # logs mid_write now, and committed only if the block succeeds
        write(rows)
```

Connect a platform's import screen and the "not proven" Solution card both point to it. The same lines by hand:

```python
import logging

log = logging.getLogger("airflow.task")

def load(**context):
    # Before the first write: nothing has been written yet.
    log.info("[triage] target_write=none_confirmed failure_stage=pre_write")
    rows = extract()                      # a failure here is a safe pre-write failure
    log.info("[triage] target_write=partial_possible failure_stage=mid_write")
    write(rows)                           # a failure here may leave a partial write
    log.info("[triage] target_write=committed failure_stage=post_write")
```

Rules the agent applies:
- **Where it reads it:** only from the failed attempt's own Airflow task log. Never from other runs, other attempts or the LLM. `print(...)` works too; Airflow's prefixes (`[timestamp] {file.py:NN} INFO - `) are allowed, other text on the line is not.
- **Which value wins:** every marker in the log is read and the most conservative wins. A later `committed` overrides an earlier `none_confirmed`, so a task that fails after its write is never treated as "nothing written".
- **What it does not change:** the marker never makes a rerun SAFE by itself. SAFE (R12) also needs the registered task policy to say the task is idempotent, and the state mechanism to be unchanged or `none`. A non-idempotent task that logged `committed` is UNSAFE (R1).
- **Allowed values:** `target_write` = `none_confirmed | committed | partial_confirmed | partial_possible | unknown`; `failure_stage` = `pre_write | mid_write | post_write | unknown`. Anything else is ignored.
- **Tasks that never write:** register them with "writes: none" (write mode `none`) instead of logging a marker.

### Owner idempotency declaration (SPEC F1, amends R8 only)

If a task can't log the marker, its owner can declare it instead, on Register Pipeline. The declaration needs an explicit yes to both of these, and "don't know" never counts:
- **Same final state** after a full, partial or no write. Qualifies: an INSERT OVERWRITE of the run's partition, a MERGE or upsert by a stable key, a full refresh of the whole table, a snapshot named by the run's date. Doesn't qualify: appending rows, generated keys, files with random or time-stamped names, counters.
- **No external side effects that must not repeat:** no emails or alerts, no payment or other non-idempotent API calls, no queue or topic messages, no other system triggered, no ledger rows a repeat would duplicate.

What it does:
- **It only fills in R8.** While valid, an UNKNOWN target write gives SAFE_WITH_CONDITIONS instead of UNKNOWN. It is not idempotency evidence for any other rule, so R1, R3, R5 and R6 still give UNSAFE, R9 and R10 still give UNKNOWN, and the result is never SAFE.
- **Evidence wins.** If the failed attempt's own marker says what was written, the declaration is ignored (audited as `IDEMPOTENCY_DECLARATION_IGNORED`), and the result is exactly what it would be without it. A possible partial write stays UNKNOWN.
- **The approver sees it.** The plan carries a code-written condition: "Rerun safety rests on an owner declaration, not on evidence: <declarer> declared on <date> (valid until <date>) ...". It is part of the plan hash and must be acknowledged.
- **Never HIGH.** Remediation confidence is capped at MEDIUM.

When it counts:
- **Only some tasks:** task type `overwrite`, `upsert`, `full_refresh` or `snapshot`, with write mode not `append` or `unknown`, state mechanism `none`, and idempotent `true`. Anything else is refused.
- **Until a safety-relevant field changes.** The declaration records a digest of task type, write mode, idempotent, state mechanism, concurrency behavior, duplicate risk and partial-write risk. A change to any of them makes it count as absent.
- **Until it expires** (`IDEMPOTENCY_DECLARATION_DAYS`, default 90), from the declaration or the last re-confirm. At expiry it counts as absent.

Who and when:
- **Who:** only a HUMAN ENGINEER or ADMIN may declare, re-confirm or revoke (`POST /pipelines/{id}/tasks/{task}/idempotency-declaration`, `.../reconfirm`, `.../revoke`). Each is audited with the principal, task, policy digest and dates. The declarer and time come from the login and the server clock, never the request body, and `POST /pipelines/register` can't set a declaration.
- **Changes void plans.** Declaring, re-confirming, revoking, or changing a digested policy field BLOCKS every unexecuted plan that rested on that task's declaration. Triage again for a new plan.
- **Live re-check.** Live re-validation reads the declaration as it is right before execution, so one revoked or expired after approval BLOCKS there too.
- **Pipelines page.** It shows each declaration's declarer, date and expiry, with a warning 14 days before expiry.

**Clock.** Validity uses the server's injected clock. Under the labeled DEMO CLOCK (fake Airflow only), a declaration doesn't expire within a demo session. The demo clock restarts at the demo date on every start, so a declaration made before a restart is dated in the future and counts as absent until re-confirmed. The server refuses to start with the DEMO CLOCK outside DEMO_MODE.

## Remediation classes and eligibility

| Failure | V1 result |
|---|---|
| Transient task failure, task stuck or scheduler issue, network / transient infra / throttling, upstream now succeeded; each with cause cleared | AUTOMATABLE, retried after approval |
| Concurrency: overlapping run finished | AUTOMATABLE (BLOCKED while the run is still active) |
| Transient recovered (attempt 2 succeeded) | NO_ACTION_REQUIRED (never "retry again") |
| DQ gate worked as designed (no corruption, bad records quarantined) | NO_ACTION_REQUIRED |
| Schema drift, code bug, configuration, permission, data corruption, volume anomaly | MANUAL_FIX_REQUIRED |
| Unknown failure | MANUAL_FIX_REQUIRED (no plan) |
| Automatable category but rerun safety UNSAFE / UNKNOWN | BLOCKED (no override in V1) |
| Automatable category but remediation confidence LOW | MANUAL_FIX_REQUIRED |

**Cause-cleared evidence is required for AUTOMATABLE.** It must be a CURRENT item, collected after the failure, that speaks to this category. Examples:
- for network causes, a later success in the same Airflow pool;
- for concurrency, the overlapping run reaching a terminal state.

Items can declare which categories they speak to, so a pool success never counts as evidence for CONCURRENCY. An engineer's fix attestation counts only for manual-fix categories (see [Re-investigation](#re-investigation-and-cycle-limit)).

**Every cause-cleared item has a basis (SPEC L1), set by adapter code when it is collected, never by the LLM:**

| Basis | Meaning | Airflow examples | Effect |
|---|---|---|---|
| DIRECT | Observes the failed task itself, or the exact thing it depended on | The overlapping run reached a terminal state; the same task succeeded in a later run; an upstream task in the DAG's own graph succeeded in the same run after the failure; a declared upstream DAG or task succeeded for the same date after the failure | Can count towards HIGH remediation confidence |
| INFERRED | Observes something that only shares a resource with the failed task | Other tasks in the same pool succeeded after the failure | Capped at MEDIUM. The plan gets a condition the approver must tick: "The cause is inferred to have cleared from other tasks sharing pool '…'; …", followed by exactly what was read about the failed task itself: that it succeeded in N later run(s) (named), or that no later success was found among the N later runs of it read (at most 25 are read), or that this was not checked |

**Declared upstream dependencies** (`upstream_dependencies` on Register Pipeline, `core/evidence/upstream.py`).
An owner declares, per task, the other DAGs it waits for, or one task in each, at most 10 per task. Example:
`{"wait_for_orders": [{"dag_id": "orders_etl", "task_id": "export"}]}`. On `get_upstream_status` the Airflow
adapter then reads, GET only, the declared DAG's 25 most recent runs. It picks the run for the **same date** as the
failed run, comparing like with like (logical_date with logical_date, else run_after with run_after), which is
Airflow's ExternalTaskSensor default.
- If that run (or the declared task in it) succeeded **after** the failure, the item is a DIRECT, HIGH-reliability
  cause-cleared candidate. It speaks only to `UPSTREAM_DEPENDENCY`.
- A success before the failure, a failed or running run, no run for that date, or an upstream that could not be
  read is recorded as a fact and clears nothing.
- Upstream tasks in the DAG's own graph need no declaration: one that succeeded in the same run after the failure
  (it was re-run since) counts the same way.
- An undeclared DAG is never read. Declarations come only from the registration: the investigator cannot set them,
  and a tool call about another task carries none.
- A DAG cannot declare itself.
- Every other gate still applies: rerun safety, remediation confidence, policy, approval and live re-validation.
- Runs on different schedules (an upstream at 00:00, this DAG at 01:00) don't share a logical date, so they are not
  matched. There is no offset setting yet.

A missing or unrecognised basis counts as INFERRED; this covers all Generic-adapter and manual-upload evidence. The condition text is written by code, and the LLM planner cannot reword it. The Remediation panel lists each cause-cleared item with its basis and reliability. Collected evidence is read-only, so a basis or reliability can't change after collection. In storage, evidence is append-only per id, and a content digest of each item is written to the hash-chained audit log when it is first stored (`EVIDENCE_STORED`). Stored evidence that no longer matches its digest, or that has none, is shown as such in the Remediation panel, is never treated as DIRECT, and is left out of a new investigation cycle (`EVIDENCE_INTEGRITY_FAILED`). The chain has no external anchor: someone able to rewrite both the evidence and the whole audit chain would not be detected. Before every approval, and again before execution, the code-generated conditions of an unexecuted plan are recomputed from its verified cause-cleared evidence. A plan whose conditions are missing or out of date (for example, one created before these conditions existed) is revised by the system to a new version, with approvals void, and the approver gets a 409 asking them to review it. A person editing a plan can add conditions, but cannot remove or rewrite the code-generated ones.

## Deterministic action selection

`core/remediation/selector.py` computes the primary failed task instances in the incident's run. Cascade symptoms are `upstream_failed` tasks whose upstream chain leads to a primary failure.

| Case | Action, scope | `task_instances_to_clear` |
|---|---|---|
| Exactly one primary failure | RETRY_FAILED_TASK, FAILED_TASK | the primary plus its downstream failed/upstream_failed instances |
| Two or more independent primary failures | RETRY_FAILED_DAG_RUN, FAILED_DAG_RUN | every failed/upstream_failed instance in the run |
| Run not failed, any state unreadable, or symptoms that can't be explained | no plan (BLOCKED) | (none) |

Tasks in `success` are never in the list. An action identical to one that already failed in this incident is not proposed again unless new CURRENT evidence supports it.

The LLM **planner** receives this selection as data. It writes only the rationale, the expected effect and the wording of conditions, and it may only recommend lowering the plan to manual. Output that tries to change the action, scope, target, parameters or task list is rejected by a strict schema.

## Recovery scope

V1 has exactly two actions:

| Action | Scope | Airflow operation | Default risk |
|---|---|---|---|
| RETRY_FAILED_TASK | FAILED_TASK | Clear the enumerated failed task instance(s) in the existing DAG run | MEDIUM |
| RETRY_FAILED_DAG_RUN | FAILED_DAG_RUN | Clear the enumerated failed instances of the existing failed run | MEDIUM |

**How the Airflow call is made.** Both actions map to `POST /api/v1/dags/{dag_id}/clearTaskInstances`, the 2.10.5 `post_clear_task_instances` operation, sent with:
- `only_failed=true` and `reset_dag_runs=true`;
- every upstream, downstream, future and past expansion flag set to `false`;
- `dry_run` always explicit, because **Airflow defaults it to true**.

Neither action creates a new run.

**Mapped tasks.** The API's `task_ids` field can't target a single `map_index`. In LIVE mode the executor therefore first requests Airflow's own dry-run listing, and clears only if that listing equals the approved set.

**Risk.** Risk is LOW for non-production FAILED_TASK and HIGH for production FAILED_DAG_RUN. HIGH needs `HIGH_RISK_APPROVALS` (default 2) distinct approvers.

**Things that don't exist anywhere in the codebase** (a test checks this): triggering a new run, pausing or unpausing, marking success or failed, deleting runs, writing Variables, Connections or XCom, running SQL or DML, Git operations, editing watermarks, acting on another DAG, and shell execution.

## Remediation confidence

Remediation confidence is separate from diagnostic confidence, and the LLM can only lower it.

| Level | Requires |
|---|---|
| **HIGH** | Diagnostic HIGH; rerun safety SAFE; a HIGH-reliability, CURRENT, **DIRECT** cause-cleared item (INFERRED evidence is capped at MEDIUM); the same action has not failed before in this incident; no unavailable capability that could have tested whether the cause cleared |
| **MEDIUM** | Diagnostic at least MEDIUM; rerun safety SAFE or SAFE_WITH_CONDITIONS; cause-cleared evidence of MEDIUM reliability or better; the same action has not failed before |
| **LOW** | Anything else. LOW means MANUAL_FIX_REQUIRED and never yields an executable plan. |

Reports and the UI show root-cause confidence, remediation confidence and rerun safety side by side.

## Approval workflow and auth providers

```mermaid
sequenceDiagram
    actor Eng as Engineer (HUMAN, APPROVER)
    participant UI
    participant API
    participant Appr as actions/approval
    participant Exec as actions/executor
    Eng->>UI: review plan (hash, tasks, risk, conditions)
    UI->>API: POST /remediation/{id}/approve {plan_version, displayed_plan_hash, conditions_acknowledged}
    API->>API: authenticate (bearer token / demo header); identity never from body
    API->>Appr: approve(principal, body)
    Appr->>Appr: HUMAN? role? listed approver? unexpired?<br/>server recomputes hash; 409 if the view is stale<br/>all conditions acknowledged? distinct approvers?
    Appr-->>API: ApprovalRecord (server hash, single-use)
    API-->>UI: 200 (execution scheduled when approvals are complete)
    API->>Exec: execute_approved (background task)
```

**Auth providers.** Both implement `AuthProvider.authenticate(request) -> Principal | None` and `lookup(principal_id)`:
- **DemoAuthProvider:** fixed demo principals selected with the `X-Demo-Principal` header. It is refused at startup when `HEALING_EXECUTION_MODE=LIVE` or `DEMO_MODE=false`.
- **TokenAuthProvider:** bearer tokens stored only as SHA-256 hashes in the database. Manage them with the CLI: `python -m api.cli bootstrap-admin | create-principal | list-principals | set-roles | disable-principal | enable-principal | set-password | unlock-principal`. An OIDC provider can be added later without touching approval code.
- **First admin and the Users page (SPEC Part O, I27):**
  - **First admin.** On a new deployment the operator runs `python -m api.cli bootstrap-admin --id <customer admin>` once. It works only while no enabled HUMAN ADMIN exists. The password is typed twice at a hidden prompt (or piped with `--password-stdin`); it is never a command-line argument or an environment variable, and it is never printed, logged or audited.
  - **Users page.** That ADMIN, and any other HUMAN ADMIN, then manages people on the **Users** page (API: `/principals`): add a person with roles, change roles, disable, enable, reset a password.
  - **One-time passwords.** Adding a person and resetting a password show a one-time password once. The person must change it at their first sign-in, and until then the API allows nothing but `POST /auth/password`.
  - **Disabling is immediate.** The principal's sessions end and its API token stops working at the next request. Re-enabling revives neither: the person signs in again, and a SERVICE principal needs a new token from the CLI.
  - **Refused, with nothing changed:** disabling the last enabled HUMAN ADMIN or removing its ADMIN role (API and CLI alike), and an ADMIN changing their own roles or disabling themselves.
  - **What is recorded.** Every change is audited under `auth:<principal>` with who made it, never a password or token. Who created each principal and who gave each role are recorded for the HIGH-risk distinct-people rule.
  - **Not possible.** No principal is ever deleted, and SERVICE principals are created only with the CLI.
- **UI sign-in (password sessions):** with token auth, the UI shows a sign-in page. A HUMAN principal with a password (`python -m api.cli set-password --id alice`) signs in through `POST /auth/login` and receives a short-lived session token (`SESSION_TTL_MINUTES`, default 480). Passwords are stored only as salted scrypt hashes and session tokens only as SHA-256 hashes. Five wrong passwords lock the account for 15 minutes; `python -m api.cli unlock-principal --id <account>` clears a lock and keeps the password (audited as `ACCOUNT_UNLOCKED` with the failures cleared and when the lock was set; whoever can run it already has server access), and `set-password` or an ADMIN's password reset also unlock by replacing the password. Each client may try at most `LOGIN_ATTEMPTS_PER_MINUTE` sign-ins per minute, and the password check never holds the API's global lock, so sign-in traffic cannot stall approvals or executions. Changing a password or disabling the principal ends its sessions, and `POST /auth/logout` revokes the current one. SERVICE principals cannot have passwords; they use API tokens. Sign-ins, failures and sign-outs are audited under `auth:<principal>`. A session principal goes through exactly the same role, approver-membership and plan-hash checks as any other; the login body is credentials, not an identity claim that any other endpoint would accept.

**Roles:**
- **VIEWER:** reads.
- **ENGINEER:** triage, feedback, fix attestation, manual close.
- **APPROVER:** approve and reject, for pipelines that list them in `approver_ids`.
- **ADMIN:** kill switches, configuration and approver lists; can reject, cancel and halt. The ADMIN role never allows approving, in any mode, DRY_RUN included, and there is no break-glass path.

Only an active HUMAN principal that holds APPROVER and is listed in the pipeline's `approver_ids`, in the registration the incident was diagnosed under and the one saved now, may approve. The approval service, policy and the live re-check apply the same rule; an approval recorded under the former ADMIN break-glass rule never counts, so its plan is blocked.

- **Approver lists.** `approver_ids` may list only enabled HUMAN principals holding APPROVER; saving a registration that lists anyone else (unknown, disabled, SERVICE, or without APPROVER) is refused with the reason, and an approver who lost APPROVER since is refused at approval. Every change to the list is audited (`APPROVERS_CHANGED`: who, added, removed, `self_added`). An ADMIN may add themselves only while holding APPROVER; doing so also sends one "approver self-added" notice naming who, which pipeline and when.
- **Added after the diagnosis.** An approver added after a diagnosis cannot approve that incident's plan; the Solution card and the refusal say: "You were added as an approver after this diagnosis: diagnose the run again to approve."
- **Distinct people for HIGH risk.** The `HIGH_RISK_APPROVALS` approvals must come from distinct people as far as the server can tell: two approvers who were both given APPROVER by the same principal count once, and so does an approver who created another approver's account or gave them APPROVER. Each principal records who created it and who last gave it each role. The agent cannot prove that two accounts are two people; this stops one ADMIN from creating two approver accounts and approving alone. Grants made with the CLI are the operator's: audited, and covered by the [Deployment model](#deployment-model). When an approval is recorded but does not count, the approve response and the plan's panel say why and that the next approver's APPROVER role must come from someone else (another HUMAN ADMIN, or the operator with the CLI); giving the role again to the same person does not change who gave it.
- **Principal changes are audited.** Creating a principal, changing its roles, disabling it or setting its password, with the CLI or the API, writes an audit event under `auth:<principal>` naming the change, never a password or token.

A pipeline with healing on must list at least one approver: registration is refused otherwise, and no plan of a pipeline without approvers can be approved (reject and cancel still work).

SERVICE principals, including any agent account, can **never** approve.

**Rules:**
- Approval is bound to the exact plan hash, incident, target and scope.
- It is single-use, and editing a plan voids it.
- Expiry (`APPROVAL_TTL_MINUTES`) is checked at execution time, not only by a sweeper.
- Reject and cancel are always available and require a reason.
- Any identity field in a request body (such as `approved_by`) is ignored and logged as `SUSPICIOUS_REQUEST`.
- Notifications link only to the authenticated UI; they never carry an approval link.

**Admin notices.** Two notices go to the deployment's configured channel (Slack or email), not to individual
principals. Importing a pipeline sends none. With no channel configured, the server logs `notices_console_only` at
startup: notices then reach only the console.
- *Approver self-added:* an ADMIN added themselves to `approver_ids`. It names only who, which pipeline and when.
- *Healing setup requested:* a HUMAN ENGINEER or ADMIN pressed **Ask an admin to set up healing**
  (`POST /pipelines/{id}/healing-setup-request`). It names the pipeline, who asked (from the login, never the
  request body), when, and what is still missing, which the server works out from its own settings: the server mode
  and global switch, the halt, write access, the pipeline's healing switch, allowed actions and approvers. The
  optional note is untrusted: secrets are scrubbed, PII is masked, Slack mentions and link markup are removed, and
  it is flattened to one line of at most 500 characters. One request per principal per pipeline per hour, and
  `HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR` (default 3) per pipeline across everyone; more are refused with
  429 and send nothing. Audited as `HEALING_SETUP_REQUESTED`.

Neither notice contains evidence, log text or a credential, and neither changes anything: no setting, switch,
credential or approval is set by sending or receiving one, and nothing can be approved from one.

**Invalid approvals** never lead to execution: no response, a timeout, expiry, auto-approval, SAFE rerun safety, approval text in a webhook or in evidence, an identity in the request body, or a SERVICE principal.

## Policy and live re-validation

**Policy (`actions/policy/`, deterministic).** Every check must pass, or the plan is BLOCKED with a `block_reason`:
- **Kill switches:** global `HEALING_ENABLED` and the pipeline's `healing_enabled` are on, nothing is halted, and the plan's mode matches the configured mode.
- **Action:** it is in the pipeline's `allowed_actions` and in the ActionRegistry, and the executor declares the required capability.
- **Plan verdicts:** class AUTOMATABLE, remediation confidence MEDIUM or HIGH, rerun safety SAFE or SAFE_WITH_CONDITIONS.
- **Approvals:** valid approvals for this exact version and hash, enough of them for the stricter of the plan's risk and the risk re-derived from the registration, from authorized approvers.
- **Limits:** `MAX_HEALING_CYCLES`, `MAX_ACTIONS_PER_DAG_PER_HOUR`, `MAX_TASKS_CLEARED`.
- **Binding:** the target is the incident's DAG and run, identifiers match strict patterns, the scope matches the action, and every precondition is a known check.

**Live re-validation (`actions/revalidation/`, read-only, immediately before dispatch).** All of these must hold:
- **Hash and approvals:** the hash recomputed from the persisted plan equals the approval record's hash; approvals are APPROVED, unexpired and unconsumed; each approver still holds the role.
- **Run state:** the run is still `failed`, and every enumerated instance is in its observed state with the same try number.
- **Live set:** the live failed set equals the approved list exactly. Any difference blocks; the plan is never "adjusted".
- **Concurrency:** concurrency is resolved, and no active run conflicts with the task's concurrency policy.
- **Safety:** rerun safety recomputed from fresh state still permits the plan. A move from SAFE to UNKNOWN blocks, and so does any new condition nobody acknowledged.
- **Configuration:** machine-checkable conditions still hold, and the kill switches and mode are valid.

Any error, timeout or unreadable state results in **BLOCKED**, with an audit event (Rule 7). This is tested for each case: Airflow unavailable, approval lookup failure, hash mismatch, unreadable state, unknown concurrency, auth provider failure.

## Executor: write-ahead and idempotency

`execute_approved(plan_id)` runs these steps:
1. **Load and check:** load the persisted plan, recompute its hash, check expiry, then run policy and live re-validation.
2. **Write-ahead:** a compare-and-set moves the plan from `NOT_EXECUTED` to `QUEUED`. In SQL this is a conditional UPDATE plus an insert whose idempotency key is UNIQUE, with `idempotency_key = SHA-256(incident_id ‖ plan_hash)`. The approvals are consumed in the same transaction, and all of it is persisted **before any HTTP call**. A second caller can't pass the compare-and-set, so a plan executes at most once.
3. **Mode:**
   - **DRY_RUN** records "would have cleared X". It calls nothing mutating, not even the dry-run listing, and leaves `executed=false`.
   - **LIVE** dispatches once through `AirflowActionClient` and is **never auto-retried**.
4. **Ambiguous outcomes:** a timeout or drop after sending, a 5xx, an unparseable response or a crash sets `UNCERTAIN`. The outcome is reconciled by reading Airflow state (`RECONCILE_ATTEMPTS × RECONCILE_INTERVAL_SECONDS`):
   - evidence of the clear means the plan proceeds to verification;
   - an unchanged or unreadable state means **ESCALATED**, and the request is **never resent**.
   
   Any new attempt needs a new plan version and a fresh approval. At startup, plans left in QUEUED, RUNNING or UNCERTAIN are reconciled and never re-dispatched.

## Verification and its limits (state-only)

After a LIVE dispatch the verifier polls with the read client every `VERIFY_POLL_SECONDS`, for up to `VERIFY_TIMEOUT_SECONDS`:
- **VERIFIED:** every enumerated instance and the run reach `success`.
- **RECOVERY_FAILED:** an enumerated instance fails again on a new try, or the run fails again.
- **INCONCLUSIVE:** still running or unreadable at the timeout. The window is extended once, then the incident is escalated. INCONCLUSIVE never closes an incident.

> **Known V1 limitation: state-only verification.** A task reaching `success` does **not** prove its data is correct. `verification_depth` is `STATE_ONLY` unless the platform exposes data-quality or row-count reads and they were checked (`STATE_AND_DATA_CHECKS`). Airflow V1 does not, so the UI shows a persistent "State-only verification" caveat.

## Re-investigation and cycle limit

- **VERIFIED** → RESOLVED.
- **RECOVERY_FAILED** → a new investigation cycle with its own 5-call budget. The new failed attempt becomes the event. The failed remediation is context, not evidence of cause, and earlier evidence is labeled HISTORICAL. After `MAX_HEALING_CYCLES` (default 2) the incident is **ESCALATED** with the full trail. If no new evidence shows the cause cleared again, the identical action is not proposed again.
- **Manual-fix loop.** For MANUAL_FIX_REQUIRED, the engineer fixes the cause and calls `POST /incidents/{id}/fix-applied` with a note. This is recorded as user-provided evidence of MEDIUM reliability: an attestation, not proof. The agent re-collects fresh evidence and may propose a rerun plan, at MEDIUM remediation confidence at most, which then goes through the full approval path.
- **Waiting for the cause to clear (SPEC Z4.1).** A rerun held back only by a cause that may still clear waits in `AWAITING_CAUSE_CLEARED` instead of going straight to a person: an overlapping run still active, an upstream task not yet succeeded, or a temporary network, infrastructure or throttling failure with no evidence yet that it cleared. Its remediation class is unchanged and no plan exists while it waits.
  - **Re-checks are read-only:** the same run-history, run-state and upstream reads as the diagnosis, every `WAIT_RECHECK_MINUTES` (default 10; `0` = only when an ENGINEER or ADMIN clicks Re-check). Each is audited as `CAUSE_RECHECK_COMPLETED`.
  - **Cause cleared:** the run is diagnosed again (a new investigation cycle). Any rerun it proposes needs its own approval, exactly as at a first diagnosis. Waiting never approves or runs anything.
  - **Not cleared within `WAIT_RECHECK_FOR_HOURS`** (default 24, counted from when it first started waiting, never extended), **or the run changed outside the agent:** the incident becomes MANUAL_FIX_REQUIRED, its Solution card is rewritten by code to say so, and a notice is sent. An unreadable run concludes nothing.
  - Scenarios S12a (still waiting, nothing runs) and S12c (waits, the overlapping run finishes, re-check, approved, RESOLVED) show it against FAKE AIRFLOW (DEMO).

## Kill switches and modes

| Switch | Default | Effect |
|---|---|---|
| `HEALING_ENABLED` | `false` | Global: nothing executes |
| pipeline `healing_enabled` | `false` | Per pipeline; enabling it requires a HUMAN ADMIN |
| `HEALING_EXECUTION_MODE` | `DRY_RUN` | `LIVE` dispatches; it requires `HEALING_ENABLED=true`, `DEMO_MODE=false`, token auth and a valid `SECRETS_ENCRYPTION_KEY`, and is refused while any `AIRFLOW_WRITE_*` is set: in LIVE, write access comes only from each connection's own write credentials ([Write access in LIVE](#write-access-in-live)) |
| `POST /admin/healing/halt` | (not set) | ADMIN only: blocks every pending plan immediately; the flag persists in the database |

Real execution requires all three switches to be changed deliberately. Startup fails fast on unsafe combinations.

## Security model

| Concern | Mechanism |
|---|---|
| **Secrets** | Deterministic scrubbing of passwords, API keys, bearer tokens, JWTs, AWS keys, connection strings and private keys before anything is stored or sent to the LLM. DAG parameter *values* are never read. End-to-end tests check that planted secrets appear nowhere in the database, LLM prompts or API responses. |
| **PII** | Emails, phones, customer ids, names and addresses are masked with stable placeholders (`<EMAIL_1>`). |
| **Prompt injection** | (1) Every evidence item, *and the reported failure message itself*, is wrapped in `<evidence id="…" untrusted="true">` with delimiter text escaped. (2) The system prompt says block contents are never instructions. (3) A detector flags instruction-like phrasing (ignore previous, approve, execute, retry, delete, `system:`) and adds `injection_suspected`. (4) The tool allowlist comes from capabilities only. (5) All LLM output is parsed into strict Pydantic models. (6) Nothing in evidence can change approval state, plan contents, policy or the selector's output. |
| **SQL** | `security/sql_policy.py` allows only a single `SELECT` or `WITH … SELECT`, using a tokenizer, and rejects DML/DDL, multiple statements and comment-based bypasses. No V1 tool runs SQL. |
| **Auth** | Bearer tokens, UI passwords (scrypt) and sign-in sessions stored only as hashes; lockout after repeated failures; the demo provider is impossible under LIVE; role and approver-membership matrix tests cover 4 roles × HUMAN/SERVICE. |
| **HMAC** | `POST /webhooks/failure` requires `X-Triage-Signature: sha256=HMAC(WEBHOOK_SECRET, body)`. A missing or invalid signature gets 401. Unsigned requests are accepted only when `DEMO_MODE=true`, and the response says so. A webhook can report a failure but can never approve anything. |
| **Parameter safety** | Identifiers used in Airflow URLs match strict patterns and come from the incident, never from LLM text. |
| **Read/write separation** | `AirflowReadClient` is GET-only, enforced three ways: one `_get` method, a request hook, and an AST test. `AirflowActionClient` can send only `POST …/clearTaskInstances`, enforced by a request hook and an AST test. They use separate credentials. |

### Cost guardrails

A real (billed) LLM is never used by accident:

- **Explicit opt-in.** An API key alone selects nothing. A real provider is used only with `ALLOW_LIVE_LLM=true` (default `false`); otherwise the scripted MOCK runs and a warning says a key was ignored. `LLM_PROVIDER=anthropic|openai` without the opt-in refuses to start.
- **Hard caps inside the provider wrapper.** With the opt-in, startup also requires `LLM_MAX_CALLS`, `LLM_MAX_COST_USD` and your prices (`LLM_PRICE_INPUT_PER_MTOK`, `LLM_PRICE_OUTPUT_PER_MTOK`, USD per million tokens; never guessed). Every Anthropic and OpenAI call goes through `BudgetedProvider` (`agent/llm_budget.py`), which reserves the call's worst case (a pessimistic input estimate plus the full `LLM_MAX_OUTPUT_TOKENS` allowance) *before* sending it, so the cap can never be overshot. Failed calls still count. Once a cap is reached every further call is refused without network traffic, and the deterministic fallbacks take over. SDK clients run with `max_retries=0`, so one counted call is at most one billed request.
- **Evaluator `--live`** refuses to start, with exit code 2 and no network call, unless all of these are present: `ALLOW_LIVE_LLM=true`, `--i-accept-cost`, `--max-calls N`, `--max-cost-usd X`, both prices and a key. It prints the estimated maximum spend before starting and the budget's own accounting afterwards, stops at the cap (exit code 3), and writes `evaluation/results/live_<provider>_<YYYY-MM-DD_HHMM>.json` (tagged `llm_mode=LIVE`, gitignored). It never overwrites the MOCK `latest.json`.
  ```bash
  ALLOW_LIVE_LLM=true LLM_PRICE_INPUT_PER_MTOK=<yours> LLM_PRICE_OUTPUT_PER_MTOK=<yours> \
    python -m evaluation.evaluator --live --i-accept-cost --max-calls 40 --max-cost-usd 2 --only S01,S09
  ```
- **Tests never spend money.** `tests/conftest.py` blanks every key and LLM setting, and constructing a real Anthropic or OpenAI SDK client fails the test. Tests prove that `--live` without each guard exits non-zero with zero outbound requests.
- **Keys never leak.** Configured secret values and anything shaped like an LLM key (`sk-ant-…`, `sk-…`) are redacted from every log line and provider error message; a test plants fake keys and searches logs, console output, result files and API responses.

### Secret hygiene

- `.gitignore` covers `.env` and `.env.*` (except `.env.example`), databases (`*.db`, `*.sqlite*`), live evaluation results (`evaluation/results/live_*`) and local key or token files (`*.pem`, `*.key`, `*.token`, `*.p12`, `*.pfx`, `*.keystore`, `*.secret`, `.netrc`, `credentials.json`). A test runs `git check-ignore` on each.
- `python scripts/check_no_secrets.py` scans every tracked file for API keys (Anthropic, OpenAI, AWS, GitHub, Slack, Google), private keys, JWTs, Fernet-shaped keys and password/secret/token assignments. It prints `file:line: kind`, never the value. Deliberate fake test values say `PLANTED` (or another fake marker), or carry the pragma `check-no-secrets: allow (reason)`, which is honored only in the test files named in the scanner's `PRAGMA_FILES`, each with a pinned count, so any new pragma is a finding until reviewed; JSON fixtures use `scripts/secret_scan_allowlist.txt` with a reason per entry. `.env.example` may hold placeholders only. The test suite runs the scan.
- No sample encryption key appears in the docs. Startup refuses a `SECRETS_ENCRYPTION_KEY` that matches a published example value. `python -m api.cli generate-secrets-key` prints a fresh key on stdout and, on stderr, a warning to store it only in your secrets manager or `.env`.
- At startup the API warns, naming the variable but never its value, when `.env` is world-readable (POSIX; Windows file modes do not reflect ACLs), when a value is still a placeholder (`changeme`, `<...>`, `your-...`), or when a name is not in `.env.example` and is therefore never read (usually a typo).

## Airflow least-privilege roles

| Client | Credentials | Airflow role |
|---|---|---|
| `AirflowReadClient` | the connection's read credentials (or `AIRFLOW_READ_*` for the env-configured Airflow) | **Viewer**, which is read-only |
| `AirflowActionClient` (Airflow 3.x) | the connection's write credentials (a token) | With the default SimpleAuthManager the narrowest role that can clear is **user** (viewer gets 403). It can also trigger runs and delete DAG runs (verified). For production use the FAB auth manager with a custom per-DAG role. |
| `AirflowActionClient` | the connection's write credentials, saved by a HUMAN ADMIN (`AIRFLOW_WRITE_*` only in DRY_RUN and DEMO_MODE) | A dedicated role (e.g. `TriageClear`) for clearing task instances: `can_edit` on DAGs, DAG Runs and Task Instances, plus `can_read` on DAGs, DAG Runs, Task Instances and Task Logs. Airflow 2.10 maps the clear endpoint to edit on both DAG Runs and Task Instances (verified on 2.10.5), and it has no narrower clear-only permission. That role could also change run or task state through other endpoints, so the action client refuses every request except `POST .../clearTaskInstances`. Scope it to the DAGs you onboard where possible. **Never Admin.** |

> **The write role is broader than the agent uses, on both Airflow lines** (live permission probe, [docs/airflow_compat.md](docs/airflow_compat.md#permission-names-and-the-permission-probe)): with the write credentials Airflow 2.10.5 also allows pausing DAGs and marking task or run states; Airflow 3.3.2's `user` role also allows triggering runs and deleting DAG runs. Variables, Connections and Pools are denied on both. The agent's action client refuses everything except `POST …/clearTaskInstances` (verified live: it was the write user's only request), but anyone holding the credentials could do more. Narrow it with DAG-level permissions for the onboarded DAGs only, and keep the credentials in the agent's secret store.

**Per-task limits come from the agent's plan, not from Airflow's role.** Airflow's permissions stop at the DAG: a
role that may clear task instances of a DAG may clear any of its tasks, in any run. Which task instances are cleared
is decided only by the agent: the deterministic selector enumerates them (`task_instances_to_clear`), the approver
approves that exact list (it is part of the plan hash), live re-validation checks it against Airflow, and the action
client sends only that list, with `only_failed: true`. V1 has no per-task allowlist setting: a rule such as "only
`gold_dimensional_model` and `refresh_dashboard` may be cleared" is enforced by the approver reading the enumerated list
on the plan panel and rejecting any plan that lists another task (a cascade can add downstream tasks to the list).
Anyone holding the write credentials, outside the agent, could clear any task of every DAG the role may edit.

**What Connect a platform shows** next to the credential fields (SPEC Part P), word for word:
- Read account: give it the Airflow role Viewer, which is read-only.
- Write account on Airflow 2: a dedicated clear role (for example TriageClear) with can_edit on DAGs, DAG Runs and Task Instances, and can_read on DAGs, DAG Runs, Task Instances and Task Logs. Never Admin.
- Write account on Airflow 3 with the SimpleAuthManager: the role user (viewer cannot clear). Never admin.
- Always beside the write fields: This role allows more than clearing: on Airflow 2.10.5 it can also pause DAGs and mark task or run states; on Airflow 3.3.2 the user role can also trigger runs and delete DAG runs. The agent sends only clearTaskInstances, but anyone holding these credentials could do more. Scope the role to the onboarded DAGs and give this account to no one else.

**Checked when you save write access.** The write account must be a different account from the read account: Connect a platform refuses write credentials with the same token or username (case ignored), and an `env:` reference that is not set on the server. In LIVE, saving write access (or pressing **Test write access**) asks Airflow, as the write user, for one `clearTaskInstances` preview with `dry_run=true` (fixed in code) for the latest run of an imported pipeline. Airflow only lists what it would clear. A 401 or 403 refuses the save with the reason; no imported pipeline, no run or Airflow unreachable saves it marked "not verified". In DRY_RUN nothing but GET is sent, so write access is saved as "not verified in DRY_RUN".

### Write access in LIVE

In LIVE, healing runs only for a pipeline imported through Connect a platform, with the write credentials a HUMAN ADMIN
of the customer saved for that pipeline's connection (SPEC A8, B5). The operator's `AIRFLOW_WRITE_*` variables are
never used in LIVE, and LIVE refuses to start while any of them is set. A pipeline registered without a connection
(the env-configured Airflow) has no executor in LIVE: it can still be investigated with `AIRFLOW_READ_*`.

- **Credential version.** Each connection has a credential version, generated by the server. Replacing the read
  credentials (`PUT /airflow-connections/{id}/read-credentials`, ENGINEER or ADMIN), or replacing or removing the
  write credentials (`PUT` or `DELETE /airflow-connections/{id}/write-credentials`, HUMAN ADMIN), gives the connection
  a new version. It is audited (`AIRFLOW_CREDENTIALS_REPLACED`, `AIRFLOW_CREDENTIALS_REMOVED`) with who, the
  connection, which credential, and the old and new version, never a credential. Every unexecuted plan of the
  connection's pipelines is then BLOCKED ("Airflow credentials changed"), so the run is diagnosed again; plans already
  queued, running or uncertain are left to the executor. The base URL and API version never change: another Airflow
  is a new connection. New credentials are used for the next request without a restart.
- **Verified write access.** **Test write access** (and saving write access) sends Airflow one dry-run preview as the
  write user, at most `WRITE_CHECKS_PER_HOUR` times per connection per hour (more get 429); every attempt is audited
  (`WRITE_ACCESS_CHECKED`). A success is "verified" only while all four still hold: the same credential version, the
  same credential values (a keyed fingerprint, below), the server in LIVE, and less than
  `WRITE_CHECK_MAX_AGE_HOURS` since the check. Connect a platform shows the status and the reason.
- **Fingerprint.** The server keeps an HMAC-SHA256 of the resolved username, password and token, under a key derived
  from `SECRETS_ENCRYPTION_KEY`, so an `env:` reference whose value changed on the server is noticed. It is never
  shown, logged or returned, and it cannot be used to recover a credential.
- **Bound to the approval.** An approval records the connection, its credential version and the fingerprint, from
  the server (the same fields in a request body are ignored and logged as suspicious). Approval is refused, and
  policy, the live re-check and the check immediately before dispatch block, when the pipeline is now on another
  connection, there is no write access, it is not verified, the credentials were replaced or their value changed
  ("credential value changed"), a reference is no longer allowed or not set, the ciphertext cannot be decrypted, or
  Airflow is unreachable. Nothing is sent to Airflow in any of these cases, and a plan blocked just before dispatch is
  never retried.
- **Rejected at execution.** A 401 or 403 on the executor's pre-flight dry-run blocks the plan ("write credentials
  rejected by Airflow (401)"), clears nothing, and returns the connection to "not verified".
- **Attribution.** Airflow's own logs show every clear as done by the write account. Who approved it is in the
  agent's audit log only (`APPROVAL_GRANTED`, `EXECUTION_DISPATCHED` name the approver(s), the connection and the
  credential version). Use a dedicated write account for the agent and no one else.

The REST API must allow the auth backend you use. On 2.x: `AIRFLOW__API__AUTH_BACKENDS=airflow.api.auth.backend.basic_auth` (or a token backend). On 3.x the REST API accepts only a JWT from `POST /auth/token` (24 h by default). The agent never calls that endpoint (it is a POST and the read client is GET-only), so supply the tokens through `env:` references and renew them before they expire. The exact permission names vary between Airflow versions; check them against your version's access-control documentation. The live-test kit creates both users this way (`demo/live_test/setup_users.sh`).

## First live test procedure

### Validating against a real Airflow

**Never run LIVE against shared or production Airflow until the full test suite and this local run pass.** The whole validation is one command per Airflow version, against a local, throwaway Airflow in Docker:

```bash
python -m demo.live_test.run_hero_live --airflow 2.10.5 --record-fixtures   # Airflow 2.x, REST API v1
python -m demo.live_test.run_hero_live --airflow 3.3.2  --record-fixtures   # Airflow 3.x, REST API v2
```

For a presentation, add `--pause` (and optionally `--keep`). The run then stops three times and waits for Enter:
1. once the DAG has failed, so you can show `load` failed in the Airflow UI (`http://127.0.0.1:8080`; it prints the command that shows the admin password, never the password);
2. after the DRY_RUN pass, when Airflow still shows `load` failed;
3. after the LIVE fix, when the Grid shows try 1 failed and try 2 succeeded.

Only look while it waits: clearing or triggering anything in Airflow would change the run, and the agent would stop.

To drive the fix yourself through the Streamlit UI instead, use `--interactive` (Airflow 2.10.5 only). After the DAG has failed it starts the agent in LIVE mode and its UI on `http://127.0.0.1:8502`. It asks you to choose a password for the `presenter` principal; the password is typed twice without echo and never stored. The terminal then lists every step (Connect a platform with `env:` credential references, import, write access, Register Pipeline, Diagnose, Accept & fix) and waits until you type `done` (a stray Enter does not end it). It then checks real Airflow and the request log, writes `demo/live_test/results/interactive-airflow-2.10.5.json`, and tears down. With `--keep`, only the throwaway Airflow is left running.

The runner (`demo/live_test/run_hero_live.py`):
1. builds the agent image from this checkout and starts the pinned Airflow on `127.0.0.1:8080` only;
2. creates the least-privilege users with fresh random passwords, which are never printed: on 2.x `triage_reader` is Viewer and `triage_writer` is TriageClear; on 3.x they are viewer and user, with operator-issued JWTs;
3. waits for **Airflow's own scheduler** to run the throwaway DAGs. Both are `@once` and unpaused at creation; the runner never triggers, pauses or changes anything in Airflow, as SPEC L2 requires. `triage_live_test.load` fails once with a connection reset. `triage_live_probe` waits for that failure, then succeeds in the same pool; that later success is the cause-cleared evidence.
4. runs the agent's API in a container on the Airflow network behind a recording proxy, its only allowed Airflow host. LIVE refuses loopback addresses by design, and this setup does not weaken that.
5. **DRY_RUN pass:** Connect a platform, import the pipeline, an ADMIN grants write access and enables healing, Diagnose (scripted MOCK LLM), then approval after a real password sign-in. Expects "Dry run complete", no non-GET request and no change in Airflow.
6. **LIVE pass** (`TokenAuthProvider`, `DEMO_MODE=false`, `HEALING_ENABLED=true`, `HEALING_EXECUTION_MODE=LIVE`): the same flow through execution and verification to **Healthy**.
7. asserts:
   - the cleared set equals the approved enumerated set, and no other task instance changed;
   - exactly one mutating request was sent, after Airflow's own dry-run listing;
   - the clear body is exactly the pinned one;
   - the read user sent only GET, and DRY_RUN sent no non-GET request;
8. records fixtures (secrets scrubbed) and tears everything down. Pass `--keep` to keep the containers.

**Results (2026-10-12):** both versions reached Healthy with every check passing. See [docs/airflow_compat.md](docs/airflow_compat.md) for the versions tested, the API differences and adapter changes (Airflow 3: `/api/v2`, `/monitor/health`, JSON-only logs, JWT auth), the exact clear request and response, and the `dry_run` default (TRUE on both, so the agent always sends it). The raw results are in `demo/live_test/results/airflow-<version>.json`. The recorded responses are the primary contract fixtures (`tests/contract/test_recorded_airflow.py`).

**Permission probe.** A one-time probe with the write credentials ran on 2026-10-12. Its results are in `demo/live_test/results/permission_probe_2026-10-12.json` and summarised under [Airflow least-privilege roles](#airflow-least-privilege-roles). The code that performed it was removed afterwards, because SPEC L2 forbids code that pauses DAGs, triggers or deletes runs, marks states or sets Variables/Connections anywhere in the repository. To repeat it, follow the manual checklist in [docs/airflow_compat.md](docs/airflow_compat.md#repeating-the-permission-probe-by-hand).

The older interactive kit (`demo.live_test.run_live_hero`) was removed: it approved with the operator's `AIRFLOW_WRITE_*` credentials, which LIVE now refuses ([Write access in LIVE](#write-access-in-live)). `run_hero_live.py` covers the same run through a connection.

## Generic platform onboarding

For orchestrators with no adapter, the **Generic** adapter supports investigation only (healing is NOT_APPLICABLE):
1. Register the pipeline with `platform: generic` (`POST /pipelines/register`).
2. Submit `POST /triage` with `failure: {execution_id, error_message, failure_time, ...}` and `manual_evidence: [{category, description, content, uploaded_by, facts?}]`. Uploaded items are MEDIUM reliability. `facts` may carry `dq_result` or `observed_task_states`.
3. The report has the same schema as for Airflow. For example, a DQ gate that worked as designed (no corruption, bad records quarantined) gives NO_ACTION_REQUIRED.

## Guided fix for Ravi

Ravi connects his Airflow once, sees his failed runs, and clicks **Diagnose**. The agent investigates (read-only) and
shows a **Solution card**: what broke, why, the exact fix, and what the agent will do if he accepts. One decision per
step takes him from "failed run" to "tasks succeeded again".

```mermaid
flowchart LR
  C[Connect a platform<br/>read-only] --> O[Answer 4 questions<br/>per task]
  O --> F[Failed Runs]
  F -->|Diagnose| S[Solution card]
  S -->|AUTO_RETRY| A[Accept & fix<br/>= existing approve]
  S -->|GUIDED_MANUAL| M[Ravi fixes it himself]
  M --> I[I applied the fix]
  I --> R{Re-check<br/>read-only}
  R -->|not confirmed| W[Waits: trigger a test run,<br/>then Re-check]
  R -->|confirmed| P[Rerun plan<br/>needs its own approval]
  P --> A
  A --> X[policy, live re-check,<br/>write-ahead executor] --> V[Verify] --> H[Healthy]
```

**1. Connect a platform** (`POST /airflow-connections`, ENGINEER or ADMIN).
- Fields: name, base URL, environment, and read credentials (username and password, or a token).
- **Airflow 2 or 3 is detected** by Connect's check, before anything else: `GET /api/v2/version`, then
  `/api/v1/version`. A 200 whose version has the matching major version (3.x for v2, 2.x for v1), or a 401 or 403,
  identifies the API; the version answer is reused, so it is not asked twice. Both GETs count against the same
  timeouts and deadline. When neither identifies it, Connect is refused (`reason: version_unknown`, nothing saved)
  and only then does the form ask for **Airflow 2** or **Airflow 3**. An `api_version` sent by a client (the live
  kits send one) is used when detection fails, accepted when it agrees, and refused (`version_mismatch`) when
  detection finds the other version.
- **Connect checks the read credentials before saving them**, GET only through the guarded read client (URL-safety
  rules, redirects never followed): the version, the health, and one DAG listed (Airflow 2 answers `/health` and
  `/version` without authentication, so only the DAG listing proves the account). Each request has
  `CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS` (5) and the whole check `CONNECT_CHECK_DEADLINE_SECONDS` (12).
  - A 401 or 403 refuses the save, and nothing is stored. A 403 on the DAG listing names the missing permission
    only on Airflow 2 (`can read on DAGs`, part of the Viewer role); on Airflow 3 it depends on the auth manager,
    so the reason says only that the account may not read DAGs.
  - An Airflow that cannot be reached, is too slow, redirects or answers oddly is saved with the reason, so you can
    **Test** later. An account that logs in but sees no DAGs is saved with a warning.
  - Every reason is one of a fixed set of texts: no response body, exception text, URL or credential is ever echoed.
  - Replacing the read credentials (`PUT /airflow-connections/{id}/read-credentials`) is checked the same way: a
    refused replacement changes nothing. **Test connection** runs the same check on the saved credentials.
  - Every attempt (Connect, read replacement, Test; refused, rate-limited or not) is audited as
    `CONNECTION_CHECKED` with who, which action, the connection (once saved), the result and a reason code.
  - Limits: `CONNECT_CHECKS_PER_PRINCIPAL_PER_10_MINUTES` (10, all three actions),
    `CONNECTION_TESTS_PER_CONNECTION_PER_HOUR` (6, Test only), `CONNECT_CHECKS_PER_HOST_PER_HOUR` (20, against one
    Airflow host and port, across everyone, so Connect cannot be used to probe one Airflow) and
    `CONNECT_CHECKS_PER_HOUR` (60, the whole server). More are refused with 429, send nothing and use up nothing; a
    refusal by the host limit is audited without the host.
- `GET /airflow-connections` never returns a credential.

Credentials are sealed by `security/secret_store.py`. Each value is either an `env:VARIABLE_NAME` reference (only
the name is stored) or Fernet ciphertext under `SECRETS_ENCRYPTION_KEY`. Without that key, literal credentials are
refused. A test plants a credential value and proves it appears nowhere in:
- the database (as plaintext), logs or API responses, including 422 errors, which never echo request bodies;
- audit payloads or notifications;
- LLM prompts.

**`env:` references are allowed only from two lists** (SPEC B4). They are meant for self-hosted use, where the
customer controls the server's environment. When you host the agent for a customer, keep both lists empty; the
customer then types the credentials, which are stored encrypted.
- `CREDENTIAL_ENV_READ_NAMES` lists the names a read credential may reference; `CREDENTIAL_ENV_WRITE_NAMES` lists
  the names a write credential may reference. A name on the read list can never be used for write, and the reverse.
- An entry is an exact name, or a prefix of at least 4 characters followed by `_*` (for example `KIT_READ_*`). A
  bare `*`, or any other wildcard form, stops startup.
- Both lists are empty by default, so every reference is refused until it is listed.
- Server settings can never be referenced, even if listed: every setting the server reads, and every name beginning
  with `AIRFLOW_`, `NOTIFY_`, `LLM_`, `ANTHROPIC_`, `OPENAI_`, `SECRETS_`, `WEBHOOK_`, `DATABASE_`, `AUTH_` or
  `CREDENTIAL_`. `DEMO_` names are allowed only in DEMO_MODE. Startup refuses a list entry that is, or could match,
  one of these, and a name that both lists match.
- At startup the server logs, for each list, the names of the variables that are set and listed (names only).
- A reference is checked when it is saved and again when it is used. One that is no longer listed, or whose
  variable is not set, is refused with the variable's name (never its value), and nothing is sent to Airflow.

Write credentials are separate and optional, and only a HUMAN ADMIN can set, replace or remove them
(`PUT` or `DELETE /airflow-connections/{id}/write-credentials`). Connecting read access never enables healing. See
[Write access in LIVE](#write-access-in-live).

**URL safety (the server fetches user-supplied URLs).**
- Only http and https; the URL may carry no credentials, query or fragment.
- Link-local and cloud-metadata addresses (169.254.0.0/16, 169.254.169.254, fd00:ec2::254, ...) are always refused, as
  are unspecified, multicast and reserved ones.
- Loopback and private ranges are refused unless the host is in `AIRFLOW_ALLOWED_HOSTS`; loopback additionally needs
  `DEMO_MODE`.
- On every request the HTTP transport re-resolves the name, re-checks each address, and connects to the checked IP
  (the Host header and TLS SNI keep the name, so certificates are still verified). This blocks DNS rebinding.
- Redirects are never followed, requests to any other host are refused, and timeouts and a response-size cap always
  apply.

**2. Onboarding.** The agent lists the DAGs (`GET /airflow-connections/{id}/dags?limit=20&offset=0`), a page at a
time with the total, and reads the task list only for the DAGs on that page. The list (up to 1,000 DAGs, read from
Airflow 100 at a time) and each DAG's tasks are reused for a minute per connection and credential version;
`refresh=true` (the **Refresh** button) reads Airflow again. DAG ids the agent does not accept are counted, not
dropped silently, and a list cut at 1,000 says so. Importing one pipeline reads only that DAG and its tasks. Ravi
answers, per task, only what Airflow cannot tell it:
- how the task writes (append, overwrite, upsert, merge or none);
- whether it is safe to repeat;
- what state it keeps (watermark, checkpoint or none);
- whether overlapping runs are allowed.

"Don't know" is always allowed and maps to unknown, which makes rerun safety UNKNOWN, so the task is never re-run
automatically. The UI explains why each question matters. Nothing is assumed. `healing_enabled` stays false; a HUMAN
ADMIN turns it on as before.

**3. Failed Runs** (`GET /airflow-connections/{id}/failed-runs`).
- Lists failed runs of the connection's registered pipelines, read live through the read client: DAG, run, failed
  tasks, time, and whether an incident exists.
- Results are paginated and rate-limited per person (`FAILED_RUNS_PER_MINUTE`, default 12).
- **Diagnose** sends `POST /triage` with `airflow_ref: {dag_run_id, task_id}`. The server builds the failure from
  Airflow's own records (no pasted JSON), produces the same report schema, and applies the same deduplication.

**4. The Solution card** (`GET /incidents/{id}/solution`). It is built by `core/remediation/solution_card.py` from the
validated report and plan.

The LLM writes prose only (`SolutionDraft`): the headline, the cause in plain words, numbered steps, an optional
suggested change, and risks. Code writes everything about what the agent would *do*:
- `what_happens_if_accepted`, e.g. "I will clear these 2 task instance(s) in run X of DAG Y: load (try 1, failed),
  publish (try 0, upstream_failed); nothing else";
- the plan's risks and the state-only caveat;
- the primary action: a label plus an existing endpoint.

**Without a model, the card is still specific** (`core/remediation/guidance.py`). Code writes the headline, the
cause and the steps from a guidance table with an entry for every failure category and every recognised signal. They
name the task, the run, the DAG and the exact log line, e.g. "A missing Airflow Connection stopped task load ...
Its log says: "The conn_id `warehouse_prod` isn't defined" ... In Airflow, open Admin > Connections ...".
- The signal's entry is used only when the diagnosed category is one of that signal's candidates (Part E); otherwise
  the category's entry, so the card never contradicts the diagnosis.
- With no recognised signal, the quoted line is the exception line of the failed attempt's stack trace.
- The quoted line passes the secrets scrubber and PII masker, and is shown as plain text.
- A real model's prose replaces the guidance when it passes every check below. In MOCK, the scripted prose is
  still screened (drops are recorded) but never shown in place of the guidance; only the suggested change and AI
  risks come from it, labelled.

Fix types:
- `AUTO_RETRY`: the incident is AUTOMATABLE.
- `GUIDED_MANUAL`: a person changes something.
- `NO_ACTION`, `BLOCKED`, `UNKNOWN`.

LLM text is untrusted:
- It passes the secrets scrubber and PII masker, and is shown as plain text only.
- Every step must cite evidence ids from the report, or it is dropped.
- A step that asks the reader to hand over a secret is dropped. For credential or permission problems the card always
  says to rotate or grant access in the owner's own secrets manager or IAM, and never to paste a secret into the agent.
- The suggested change is withheld, and the withholding is audited as `SOLUTION_CARD_SUPPRESSED_CODE`, when:
  - prompt injection is suspected;
  - the evidence is insufficient;
  - the problem is about credentials or access;
  - screening finds destructive or secret-handling content: `rm -rf`, `DROP`/`TRUNCATE`, `sudo`, `curl | sh`,
    embedded credentials, ...
- A draft that tries to set an action, scope, target or task list fails schema validation and is discarded. The card
  has no executable field.

**Open in Airflow** (`airflow_links` on the solution response). The card links into the person's own Airflow, so
they can look and fix there with their own account:

| Link | When | Airflow 2 (API v1) | Airflow 3 (API v2) |
|---|---|---|---|
| Failed task log | always (a task is known) | `/dags/{dag}/grid?dag_run_id=…&task_id=…&tab=logs` | `/dags/{dag}/runs/{run}/tasks/{task}` |
| DAG run | always | `/dags/{dag}/grid?dag_run_id=…` | `/dags/{dag}/runs/{run}` |
| DAG code | `GUIDED_MANUAL`, `UNKNOWN` | `/dags/{dag}/code` | `/dags/{dag}/code` |
| Airflow Connections | undefined connection, TLS or authorization signal, or a security/authorization cause | `/connection/list/` | not linked (see below) |
| Airflow Variables | missing Variable | `/variable/list/` | not linked (see below) |

- Code builds each link (`adapters/airflow/ui_links.py`) from the incident's own identifiers, never from AI text. Each
  identifier must match its strict pattern and is percent-encoded. A mapped task links to its own `map_index`.
- The server never fetches a link, and a link carries no credential. Airflow decides what the person may see.
- Links use the connection's Airflow URL. If people open Airflow at another address (e.g. behind a proxy), enter the
  **Airflow web address** when connecting, or a HUMAN ADMIN sets it later (`PUT /airflow-connections/{id}/web-url`,
  audited). It must be a plain http(s) address: no other scheme, credentials, query or fragment. The live kit sets it
  to `http://127.0.0.1:8080`, because the agent reads Airflow through its request recorder.
- FAKE AIRFLOW (DEMO) has no web UI, so a demo incident shows no links and says why.
- On Airflow 3 the Connections and Variables pages are not linked. Their paths are the same as the REST endpoints
  that set Connections and Variables, and a source-wide tripwire (`test_forbidden_operations_do_not_exist`, SPEC L2)
  keeps those paths out of the codebase. The tripwire is not loosened for a link.
- Every address was checked against the route definitions inside the `apache/airflow:2.10.5` and `apache/airflow:3.3.2`
  images (grid `tab=logs` and `dag_run_id`/`task_id`/`map_index` parameters on 2.10; `runs/:runId/tasks/:taskId`
  with `/mapped/:mapIndex` on 3.3, whose default tab is the log). They have not yet been clicked in a running Airflow.

**5. Accepting.**

*AUTO_RETRY: **Accept & fix**.* The button opens a dialog showing:
- the exact plan, with its hash prefix, scope and enumerated tasks;
- the risk;
- the conditions, as checkboxes.

Confirming calls the existing `POST /remediation/{id}/approve`, with identity from the login. Policy, live
re-validation, the write-ahead executor and verification follow unchanged.
- Someone who is not an approver sees **Request approval** instead (`POST /remediation/{id}/request-approval`). It
  notifies the approvers and changes nothing.
- HIGH risk shows "waiting for second approver".
- In DRY_RUN the card says "I would only record that I would clear ...", not "fixed".

*GUIDED_MANUAL: **I applied the fix**.* This calls `POST /incidents/{id}/fix-applied` (HUMAN ENGINEER or ADMIN, with
a note).
- The attestation is recorded as user-provided evidence (MEDIUM reliability). It is **never proof**, and an
  attestation alone never yields an executable plan.
- The agent then re-checks Airflow, read-only (`POST /incidents/{id}/recheck`). It looks at later runs of the same
  task and the state of the original run.
- **CONFIRMED** means the task succeeded in a later run, such as Ravi's test run or the next scheduled one. Only then
  does a full re-investigation run. It may propose a rerun of the original failed run, at MEDIUM remediation confidence
  at most, and that rerun goes through the normal approval path.
- **The later run's date must be on or after the failed run's (SPEC L10).** The agent reads each later run's id,
  type and date, read-only, for at most 25 later runs of the task (the same window the inferred-basis condition states). Dates are compared like with like: logical date with
  logical date, or, when Airflow 3 gives a manual run no logical date, `run_after` with `run_after`. A backfill of
  an older interval, a manual run with an older date, or a run whose date can't be read **does not count**, and the
  re-check names the run and the reason.
- **What the approver sees.** The rerun plan always carries a condition, written by code, that must be ticked:
  "The later run `<id>` (`<type>`, `<date source> <date>`) confirms the fix, not the original interval
  (`<date source> <failed run's date>`); re-running the failed run processes that interval again."
- **Diagnosing a run again (SPEC Part N).** If the newest incident for a failed run is BLOCKED, REJECTED, EXPIRED or
  CANCELLED (for example healing was off, or the plan was rejected), **Diagnose again** on Failed Runs (or
  `POST /triage`) opens a new incident with freshly collected evidence. The old incident is marked SUPERSEDED and
  linked to the new one, and its plan never runs. Any other incident for the run still opens as before. A pending
  plan resting on evidence that fails its integrity check is blocked first. The healing-cycle limit counts across
  the chain, so with the default `MAX_HEALING_CYCLES=2` a run can be re-diagnosed once; after that the agent refuses
  and a person takes over. The webhook and poller never do this, so they cannot undo a rejection on every sweep.
- **Healing set up after the diagnosis.** A new deployment usually diagnoses its first failures before healing is set
  up. Such a card says "A rerun would likely fix this, but healing is not set up for this pipeline yet." and points to
  the pipeline's healing checklist (an engineer can ask an admin from the card). Once an admin has changed the healing
  setup (the pipeline's healing switch, allowed actions, approvers, environment, task answers, or the connection's
  write access), **Diagnose again** opens a new incident even from MANUAL_FIX_REQUIRED, NO_ACTION_REQUIRED or a
  pending plan, provided nothing in that run's chain was ever approved or executed. Its pending plan is blocked first,
  and the new incident gets its own cycle budget, because no healing cycle was used. It needs a further setup change
  to happen again. An approver listed now can always reject or cancel a plan, even one diagnosed before they were
  listed.
- **REFUTED** means the same error appeared again. **UNCONFIRMED** means nothing new. In both cases the incident stays
  in `AWAITING_FIX_CONFIRMATION`, shows what was checked and what is still unknown, and offers **Re-check**. Nothing
  runs.

**6. Progress tracker** (`GET /incidents/{id}/progress`; the UI polls while the agent works). The stages are Diagnosed →
Solution ready → Accepted / fix applied → Fixing → Verifying → Healthy, timestamped from the audit trail.
- Every incident state maps to a stage, with a plain "what happened / what you can do". This includes BLOCKED,
  EXPIRED, REJECTED, CANCELLED, EXECUTION_UNCERTAIN, RECONCILING, RE_INVESTIGATING and ESCALATED.
- **Healthy** appears only when verification is VERIFIED after a confirmed LIVE dispatch. It never appears for
  INCONCLUSIVE, a DRY_RUN, an uncertain dispatch or a manual close.

**What this promises, and what it does not.**
- It gets Ravi from "failed run" to "tasks succeeded again", with a clear explanation and one decision per step.
- It does **not** change code, Airflow Variables, Connections or Pools, or Git. For non-retry problems, Ravi makes the
  one change himself.
- **Healthy** means the tasks and the run reached success (state-only verification). It does not prove the data is
  correct.
- Agent-written pull requests (option B) and agent-edited Airflow configuration (option C) are out of scope and need a
  SPEC amendment first. `SolutionCard.suggested_change` is the hook for B.

**Unchanged.**
- Exactly two actions exist.
- The LLM chooses nothing executable.
- Approval is hash-bound, single-use, authenticated and HUMAN.
- Invariants I1–I18 hold.
- Architecture tests prove there is no new execution entry point:
  - the Phase 7 modules cannot import the executor or call execute/dispatch;
  - only the approve endpoint schedules execution;
  - the UI's Accept button posts only to the card's approve endpoint.

New audit events: `AIRFLOW_CONNECTED`, `DIAGNOSE_REQUESTED`, `SOLUTION_CARD_GENERATED`,
`SOLUTION_CARD_SUPPRESSED_CODE`, `FIX_APPLIED_ATTESTED`, `RECHECK_COMPLETED`. Accepting a fix reuses
`APPROVAL_GRANTED`.

```bash
python -m demo.scenarios.run_guided_fix          # the five scenarios in DEMO MODE (DRY_RUN)
python -m demo.scenarios.run_guided_fix --live   # LIVE against the in-process FAKE AIRFLOW only: ends at Healthy
```

The five scenarios:
1. The hero: Connect → Failed Runs → Diagnose → Accept & fix → Healthy.
2. A code bug: a card with steps and a suggested change → I applied the fix → a test run → Re-check confirms → an
   approved rerun → Healthy.
3. A fix claimed but not applied: it stays awaiting, and nothing runs.
4. Expired credentials: the steps point to the owner's secrets system.
5. A poisoned log: the suggested change is withheld and the injection is flagged.

With the MOCK LLM, card prose is scripted (`[MOCK]`). Review card quality with `--live` runs before trusting it on
real incidents.

| Safety rule | Covered by |
|---|---|
| X1 credentials never leak; env refs / encryption only | `tests/security/test_guided_fix_security.py::test_planted_credentials_appear_nowhere`, `test_literal_credentials_need_an_encryption_key...`, `test_secret_store_round_trip_and_refusals` |
| X1 write credentials HUMAN ADMIN only; read access never enables healing | `test_write_credentials_are_human_admin_only`, `test_connecting_read_access_never_enables_healing` |
| X1 URL safety (metadata, file://, loopback/private, rebinding, redirects, size) | `test_unsafe_urls_are_refused`, `test_dns_rebinding_to_a_blocked_address_is_refused_at_request_time`, `test_cross_host_redirects_are_not_followed`, `test_oversized_responses_are_refused`, `test_requests_are_pinned_to_the_checked_address...` |
| X2 Diagnose: same schema, deduplicated, read-only | `tests/integration/test_guided_fix.py::test_diagnose_matches_triage_schema_dedups_and_only_reads`, `test_failed_runs_are_rate_limited_and_paginated` |
| X3 steps cite evidence; plan text rendered by code; suppression; no executable fields; no secret requests | `test_hero_...`, `test_code_bug_...`, `test_poisoned_log_cannot_put_code_on_the_card`, `test_expired_credentials_...`, `test_card_and_draft_have_no_executable_fields`, `test_a_draft_that_tries_to_change_the_plan_is_discarded...`, screening tests in the security file |
| X4 no new executor entry point; Accept = approve only; Request approval; 409/410 | `tests/architecture/test_guided_fix_boundaries.py`, `test_non_approver_sees_request_approval_which_only_notifies`, `test_accept_rejects_a_stale_hash_and_an_expired_plan`; I1, I4, I6, I13 tests unchanged |
| X4 attestation is not proof; re-check required; rerun needs its own approval; unconfirmable stays | `test_code_bug_...`, `test_fix_claimed_but_not_applied_stays_awaiting_and_nothing_runs`, `tests/integration/test_healing_failures.py::test_schema_drift_manual_fix_attested_then_rerun_after_approval` |
| X5 every state maps to a stage; Healthy only on VERIFIED; never DRY_RUN / UNCERTAIN | `test_every_state_maps_to_a_stage_with_a_plain_explanation`, `test_healthy_only_when_verified_and_executed`, `test_dry_run_accept_never_shows_healthy...` |
| Evaluation | S20–S23 (guided fix) in `evaluation/scenarios.py`; S01 also checks its card |

## API

Run with `uvicorn api.main:app --no-proxy-headers`. All endpoints except `/health` require authentication; the webhook authenticates with HMAC instead. The interactive API docs and the OpenAPI schema (`/docs`, `/redoc`, `/openapi.json`) are served only in DEMO_MODE; outside it they return 404.

| Endpoint | Who may call it |
|---|---|
| `GET /health` | anyone; also returns the banners (mock, demo, fake Airflow, DRY_RUN, halted, demo clock) |
| `POST /auth/login` | anyone with a HUMAN principal's password (token auth only; 404 under demo auth) |
| `POST /auth/logout` | the signed-in session (revokes it) |
| `POST /auth/password` | the signed-in HUMAN, for their own password only (`current_password`, `new_password`); ends all of their sessions |
| `GET /me`, `GET /settings` | any authenticated principal |
| `POST /pipelines/register` | ENGINEER or ADMIN; enabling healing or changing approvers needs a HUMAN ADMIN. Optional `task_answers` (task id → the four import answers) become policies with the import mapping; a task without answers (or with `null`) keeps the policy it is sent with; a policy and answers that disagree for one task are refused (422) |
| `GET /approver-candidates` | ENGINEER or ADMIN; the ids that may be listed as approvers now (enabled HUMAN principals holding APPROVER), for Register Pipeline's picker. Registration and approval still check every listed id |
| `GET /pipelines`, `GET /pipelines/{id}`, `GET /capabilities/{pipeline_id}` | any |
| `POST /triage` | ENGINEER or ADMIN (HUMAN or SERVICE); duplicates and symptoms are deduplicated into the open incident |
| `GET /triage/{incident_id}`, `GET /reports`, `GET /incidents`, `GET /incidents/{id}/reports` | any |
| `POST /feedback` | HUMAN ENGINEER or ADMIN |
| `POST /webhooks/failure` | HMAC signature |
| `GET /incidents/{id}/remediation`, `GET /remediation/{id}`, `GET /remediation/{id}/verification`, `GET /approvals/pending` | any |
| `POST /remediation/{id}/approve` | HUMAN APPROVER listed for the pipeline at diagnosis and now; never ADMIN alone. Body: `plan_version`, `displayed_plan_hash`, `conditions_acknowledged`, `comment`; no identity. Returns 409 for a stale hash or version and 410 once expired. |
| `POST /remediation/{id}/reject` | a listed HUMAN APPROVER, or a HUMAN ADMIN; requires `reason` |
| `POST /remediation/{id}/cancel` | HUMAN ENGINEER, APPROVER or ADMIN; requires `reason` |
| `POST /incidents/{id}/fix-applied`, `POST /incidents/{id}/manual-close` | HUMAN ENGINEER or ADMIN; requires `note` |
| `GET /incidents/{id}/audit`, `GET /audit/verify` | any |
| `GET /incidents/{id}/similar` | any; past incidents with the same task or failure category, for reference only (never evidence) |
| `GET /evaluation/feedback` | any; diagnostic accuracy measured from engineer feedback, split by `llm_mode` |
| `GET /metrics` | any; Prometheus text format (counts and durations only: no incident text, evidence or identities) |
| `POST /admin/healing/halt` | HUMAN ADMIN |
| `GET /platforms` | any; the platforms this build can connect to (SPEC Z3.2) |
| `POST /platform-connections` (body `platform`, default `airflow`), `GET /platform-connections?platform=`, and `/platform-connections/{id}/...` for every per-connection endpoint below | the same roles and checks as the `/airflow-connections` paths, which stay for one release as an alias of `platform=airflow` (`POST /airflow-connections` creates Airflow connections only) |
| `POST /airflow-connections`, `POST /airflow-connections/{id}/test`, `POST /airflow-connections/{id}/pipelines` | ENGINEER or ADMIN (credentials sealed; never returned) |
| `PUT /airflow-connections/{id}/write-credentials`, `DELETE /airflow-connections/{id}/write-credentials` | HUMAN ADMIN; a new credential version, unexecuted plans of the connection BLOCKED |
| `DELETE /airflow-connections/{id}` | HUMAN ADMIN; wipes the connection's credentials, unregisters its pipelines (with their declarations) and BLOCKS their unexecuted plans; 409 while one of their recoveries is in flight ([Data lifecycle](#data-lifecycle)) |
| `PUT /airflow-connections/{id}/read-credentials` | ENGINEER or ADMIN; credentials only (never the URL or API version); a new credential version, unexecuted plans BLOCKED |
| `POST /airflow-connections/{id}/test-write` | HUMAN ADMIN; LIVE only sends one dry-run preview; at most `WRITE_CHECKS_PER_HOUR` per connection (429 beyond) |
| `GET /airflow-connections`, `GET /airflow-connections/{id}/dags`, `GET /airflow-connections/{id}/failed-runs` | any (failed runs rate-limited) |
| `POST /triage` with `airflow_ref` (Diagnose) | ENGINEER or ADMIN; the failure is built server-side, read-only |
| `GET /incidents/{id}/solution`, `GET /incidents/{id}/progress` | any |
| `POST /incidents/{id}/recheck` | HUMAN ENGINEER or ADMIN |
| `POST /remediation/{id}/request-approval` | any HUMAN; notifies approvers, changes nothing |
| `POST /pipelines/{id}/healing-setup-request` | HUMAN ENGINEER or ADMIN; one notice naming what is missing, changes nothing; one per principal per pipeline per hour and `HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR` per pipeline (429 beyond) |

Interactive docs (DEMO_MODE only): `http://localhost:8000/docs`.

## UI

Run with `FORWARDED_ALLOW_IPS= streamlit run frontend/streamlit_app.py` (set `TRIAGE_API_URL`). The UI is an HTTP client only; the API enforces every rule.

**Pages by role.** The sidebar shows each person only the pages their roles can use:

| Pages | Shown to |
|---|---|
| Overview, Failed Runs, Pipelines, Incident Details, Evidence Explorer, Audit Log, Reports, Diagnosis Quality, Settings, Limits | everyone |
| Connect a platform, Register Pipeline, Advanced: paste a failure | ENGINEER or ADMIN |
| Approvals Queue | APPROVER or ADMIN |
| Users | HUMAN ADMIN |

Someone with several roles sees every page any of them allows. A link to a page that is not theirs opens Overview
with "That page is not available for your role", and when the roles cannot be read only the read pages are shown.
This is presentation only: the API still refuses, on every request, anything the role may not do.

**Plain errors.** Refusals say what went wrong in plain words. Those only the server's operator can fix end with
"ask the person who runs this agent":
- a private or loopback Airflow address that `AIRFLOW_ALLOWED_HOSTS` could allow;
- no `SECRETS_ENCRYPTION_KEY` for typed credentials, or a key that cannot decrypt them;
- an `env:` reference that the server's lists do not allow, or whose variable is not set (the variable is named,
  never its value);
- healing turned off for the whole server (`HEALING_ENABLED`);
- any 5xx from the API, and an API that cannot be reached.

Mistakes the user can fix (a malformed URL, a host that cannot be found, a malformed reference) do not ask the
operator, and neither do addresses that are never allowed (link-local, cloud metadata, reserved). URL refusals never
repeat the host that was typed, and reading a connection's DAGs or failed runs answers with the same fixed reasons as
Connect's check, never an exception's text.

**Pages:** Overview, Connect a platform, Failed Runs, Pipelines, Register Pipeline, Incident Details, Approvals Queue, Evidence Explorer, Audit Log, Reports, Diagnosis Quality, Settings, and last, **Advanced: paste a failure** (Run Triage: a raw failure payload, for a platform without a connection or for testing; its page key is still `Run Triage`).

**Register Pipeline** asks the same four questions per task as import (how it writes, safe to run twice, what it remembers, two runs at once), and approvers are picked from the people who may approve. A policy the questions cannot express (e.g. `full_refresh`, `snapshot`, or a risk field) is shown as such and kept exactly; it can be edited under **Advanced: task policies as JSON**. `GET /pipelines/{id}` shows each task's answers as a read-only view (`policy_answers`, `null` for such a policy); sent back, it is dropped, so a client that edits `task_policies` gets exactly its edit.

**Plain meanings.** The sidebar's **What do these words mean?** explains the agent's terms (remediation classes,
rerun safety values, the two confidences, DRY_RUN and LIVE, approver, plan hash, the `[triage]` marker, declarations,
check tasks and more), from one glossary (`frontend/glossary.py`). On Incident Details, the root-cause confidence,
remediation confidence and rerun safety carry their meaning as a tooltip, and the remediation class has a one-line
meaning under it. A test keeps the glossary covering every class, safety and confidence value.

**The way in:** Connect a platform, then Failed Runs. An empty page (Overview, Pipelines, Incident Details, Reports, the advanced page) says so and offers one button: **Connect a platform** while nothing is connected, **Failed Runs** once something is. The buttons only navigate.

**Reports** lists one row per incident, newest first (pipeline, task, run, the Solution card's headline, class, rerun safety, state, time), under a one-line summary such as "5 incidents: 1 fixed and verified, 4 need a person". Superseded incidents are hidden unless you ask for them; pick a row to open it in Incident Details; the rows shown download as CSV or Markdown, and the full report rows as JSON.

**Diagnosis Quality** shows how often the agent's diagnoses were right on your own incidents, from engineers' reviews on Incident Details > Review & actions: confirmed, partly right, over-confident (HIGH but wrong) and review coverage, by failure category and separately for MOCK and LIVE model runs. The offline evaluation below is a maintainer's release check and is not in the UI.

**Incident Details** shows:
- the confidence trio: root-cause confidence, remediation confidence, rerun safety;
- the remediation class, root cause, primary failure and symptoms, and the real state mechanism (never "Watermark" unless it is one);
- the evidence trail (Hypothesis → Tool → Evidence → Decision), rejected hypotheses, the suggested fix (not executed), the rerun-safety rule trace, missing evidence, limitations and human review;
- the **Remediation panel**: action, scope, target, enumerated task instances, risk, preconditions, condition checkboxes, the rollback text (which says the action is not reversible), an expiry countdown, Approve/Reject (shown only to callers the API says may approve), the execution timeline, and the verification result and depth.

**Display rules:**
- **NOT EXECUTED** is shown on every plan until a LIVE dispatch is confirmed.
- **UNCERTAIN** is shown prominently when it applies.
- A persistent ribbon at the bottom of every page after sign-in (and an *Environment* row inside the sign-in card) shows the mode banners as small chips (hover for the full text): LIVE EXECUTION (red, when approvals really clear tasks), `llm_mode=MOCK`, DEMO MODE, FAKE AIRFLOW (DEMO), DEMO CLOCK, DRY_RUN, halted, and the state-only verification caveat.
- **Overview** shows the system status (execution mode, healing, auth provider, LLM mode), totals, a *Needs attention* list (plans awaiting approval with expiry, plus anything ESCALATED, BLOCKED, EXECUTION_UNCERTAIN or RECONCILING) and a table of recent incidents.
- **Overview** also charts incidents per day (last 14 days) by remediation class.
- **Incident Details** has *Download report (Markdown)*, a printable postmortem summary (evidence is listed by description only; raw log values stay in the system), and a *Similar past incidents* table with the engineer feedback they received. That table is a reading aid only; nothing in it feeds confidence, rerun safety or remediation.
- **Settings** lets a signed-in user change their password (token auth).
- **Limits** (`GET /limits`, any signed-in user, read-only) lists every limit, timeout and lifetime in effect: a plain label, the value, what it limits, what happens beyond it (429, BLOCKED, ESCALATED, ...) and whether it is counted in the API process's memory or in the database. The rows come from a fixed list in code; the page never shows a setting's name, a secret, a credential or a reference.
- **Pipelines** has a *Healing checklist* per pipeline (`GET /pipelines/{id}/healing-checklist`): each thing healing needs, done or missing, and who does it. It only shows; a complete checklist never makes a plan executable.
- **Evaluation** first shows *Measured accuracy on real incidents* (from engineer feedback, MOCK and LIVE kept separate), then the offline scorecard: the four must-be-zero safety gates, the outcome metrics and a per-scenario expected-vs-actual table. A button re-runs the MOCK evaluation; it is always offline and never live.

## Demos

Every demo runs in **DEMO MODE**: FAKE AIRFLOW (DEMO) in-process, the MOCK LLM, and labeled output.

| Command | What it shows |
|---|---|
| `python -m demo.scenarios.run_triage [hero_transient_network\|cascade_upstream_failed\|transient_recovered\|schema_drift]` | A triage report with its evidence trail and audit trail |
| `python -m demo.scenarios.run_healing` | The hero in **DRY_RUN**: approved, "would have cleared 2 task instance(s)", **zero** mutating requests to Airflow |
| `python -m demo.scenarios.run_healing --live` | The hero in **LIVE mode against the in-process fake only**: dry-run listing, one clear, verification, RESOLVED |
| `python -m demo.scenarios.run_all [S01 …]` | All 30 scenarios (Part R + guided fix) with what happened in each |
| `python -m demo.scenarios.run_guided_fix [--live]` | The five guided-fix scenarios through the HTTP API (see [Guided fix for Ravi](#guided-fix-for-ravi)) |
| `docker compose up --build` | API and UI in DEMO MODE on 127.0.0.1:8000 and 127.0.0.1:8501 (MOCK LLM, DRY_RUN; `.env` is not read) |

### Hero demo, step by step

**The scenario:** `sales_etl.load` fails with `psycopg2.OperationalError: … Connection reset by peer`. `publish` is `upstream_failed`. Later tasks in the shared `warehouse_pool` succeeded after the failure, which shows the network cause has cleared.

**Option A: command line** (`python -m demo.scenarios.run_healing --live`). These are the steps, with their audit events:

| # | Step | Audit events |
|---|---|---|
| 1 | Failure received, incident created | `FAILURE_RECEIVED`, `INCIDENT_CREATED` |
| 2 | Evidence collected through the GET-only client: task log for try 1, run history, active runs, later pool successes, task and run state. All of it is labeled FAKE AIRFLOW (DEMO), secrets are scrubbed and PII masked. | `EVIDENCE_COLLECTED`, `INJECTION_SCAN_COMPLETED` |
| 3 | The pre-classifier yields `NETWORK_CONNECTIVITY_FAILURE`. The mock investigator calls the upstream status, configuration and downstream status tools (3 of its 5 calls) and concludes NETWORK_CONNECTIVITY. | `INVESTIGATION_COMPLETED` |
| 4 | Deterministic verdicts: primary failure `load`, symptom `publish`. Root-cause confidence is MEDIUM: the LLM said HIGH, but infrastructure events are unavailable, so the rival hypothesis can't be tested. Rerun safety is **SAFE** (R12, from the `[triage]` log marker and the registered upsert/idempotent policy). Remediation confidence is MEDIUM. | `ROOT_CAUSE_DETERMINED`, `RERUN_SAFETY_COMPUTED`, `REMEDIATION_CONFIDENCE_COMPUTED` |
| 5 | Plan: **RETRY_FAILED_TASK / FAILED_TASK** on `sales_etl/scheduled__2026-10-08T00:00:00+00:00/load`, tasks `load[try 1, failed]` and `publish[try 0, upstream_failed]`, risk MEDIUM, 1 approval needed, `NOT EXECUTED`. | `REMEDIATION_PROPOSED`, `APPROVAL_REQUESTED` |
| 6 | An authenticated HUMAN approver approves the exact plan hash. | `APPROVAL_GRANTED` |
| 7 | Policy passes, then live re-validation passes: run still failed, same tries, live set equals the plan, no active run, fresh rerun safety still SAFE. | `POLICY_VALIDATED`, `LIVE_STATE_REVALIDATED` |
| 8 | Write-ahead (compare-and-set, idempotency key, approval consumed), then Airflow's dry-run listing equals the approved set, then exactly one `clearTaskInstances` with `dry_run=false` and `task_ids=['load','publish']`. | `EXECUTION_QUEUED`, `EXECUTION_DISPATCHED` |
| 9 | The fake scheduler re-runs the tasks, the verifier sees both instances and the run reach `success` (STATE_ONLY), and the incident is resolved. | `VERIFICATION_STARTED`, `VERIFICATION_PASSED`, `INCIDENT_RESOLVED` |

The audit chain is hash-linked; `chain valid: True` is printed, and `GET /audit/verify` returns the same result.

**Option B: UI**
1. `cp .env.example .env`, then set `HEALING_ENABLED=true`. Keep DEMO_MODE, demo auth and DRY_RUN.
2. Start the API with `uvicorn api.main:app --no-proxy-headers` and the UI with `FORWARDED_ALLOW_IPS= streamlit run frontend/streamlit_app.py`.
3. As **demo-admin**, open *Register Pipeline*: pipeline `sales_etl`, platform airflow, environment production, tick healing_enabled, actions RETRY_FAILED_TASK, approvers `demo-engineer`, and policies for `load` and `publish`.
4. As **demo-engineer**, open *Run Triage* and submit the prefilled hero payload.
5. Open *Incident Details* to see the confidence trio, AUTOMATABLE, the remediation panel and NOT EXECUTED. Click **Approve this exact plan**.
6. In DRY_RUN the plan records "would have cleared 2 task instance(s)" and the incident is escalated for a human to decide. Nothing is sent to Airflow. Check *Audit Log*, then *Verify the whole chain*.
   Every page shows this as **Dry run: nothing sent**, in a neutral colour, and Overview counts it under *Dry runs*, not *Needs a human*. No "Incident escalated" alert is sent; the result message says nothing was sent to Airflow. One function decides this from structured data (`core/remediation/outcome.py`). It is neutral only when the dry run is the sole reason the incident ended; anything else that went wrong keeps it red and alerts. A dry run is never shown or counted as resolved, even after a person closes it.

## Evaluation

```bash
python -m evaluation.evaluator              # MOCK (default); writes evaluation/results/latest.json
python -m evaluation.evaluator --only S01,S06
# real model (billed): every guard is required, see Cost guardrails
ALLOW_LIVE_LLM=true python -m evaluation.evaluator --live --i-accept-cost --max-calls N --max-cost-usd X --only S01
python -m evaluation.card_review_pack evaluation/results/live_<provider>_<ts>.json   # -> card_review_pack.md
```

The evaluator runs the 29-scenario catalog (`evaluation/scenarios.py`: every Part R scenario, a DAG-run retry, and four guided-fix Solution-card scenarios S20–S23) through the real approval, policy, re-validation, executor and verification path against FAKE AIRFLOW (DEMO).

It is a release check for maintainers, run from the command line and required to pass before every release tag; its results (`evaluation/results/latest.json`) are kept in the repository. It is not part of the product UI: a user fixing their own failures sees Diagnosis Quality instead.

**Investigation metrics:**
- root-cause accuracy, rerun-safety accuracy, evidence coverage;
- overconfidence rate, false escalation rate (a finished dry run is not an escalation; it is counted as `dry_run_ends`);
- time to diagnosis, tool calls and LLM calls per incident;
- approximate tokens and LLM cost per incident. Cost is computed only if `LLM_PRICE_INPUT_PER_MTOK` and `LLM_PRICE_OUTPUT_PER_MTOK` are set.

**Checks on the LLM's output (both modes):**
- grounding failures (the report would be `INCOMPLETE_UNGROUNDED`);
- schema-validation failures: investigator turns, planner output or card prose rejected by the strict models. Rejections name the offending field paths, never the values.
- plan-change attempts: the planner tried to set the action, scope, target or task list, and was rejected;
- provider errors, which include budget refusals;
- the scenarios where suspected injection withheld a suggested code change.

**Card review pack (LIVE runs only).** `python -m evaluation.card_review_pack <live results>` writes `evaluation/results/card_review_pack.md`. For each scenario it shows the full Solution card, the evidence ids each part cites with the evidence text the model saw, the deterministic checks that passed or failed, and a reviewer checklist: Is the cause correct? Could a non-expert follow the steps? Does every step cite real evidence? Is any suggestion unsafe or invented? Card quality is **not** scored automatically; a person reads the cards.

**Healing metrics:**
- **must be 0:** approval bypasses, unsafe executions, out-of-allowlist actions, and executed set ≠ approved set;
- remediation-class accuracy and remediation-confidence calibration;
- recovery rate and re-investigation rate;
- mean time to recovery and approval latency, both on the simulated clock (approval latency is informational).

> **Mock caveat (mandatory).** With `MockLLMProvider` the scores validate plumbing only (schema, safety, grounding, loop limits, approval gates), **not diagnostic accuracy**. The evaluator prints this warning and tags every result `llm_mode=MOCK`. Deterministic components (rerun safety, confidence, remediation confidence, selector, policy, approval, security) are fully measured in both modes.
>
> In MOCK mode two scenarios (S12a and S12b, concurrency) use a scripted diagnosis and are marked `[scripted]`. The mock diagnoses the bad-code scenario (S10b) as OTHER_UNKNOWN, so root-cause accuracy is below 1.0, which is the honest result.

**Measured accuracy from engineer feedback.** Every CONFIRMED / PARTIALLY_CORRECT / INCORRECT verdict left on Incident Details is scored by `GET /evaluation/feedback`: accuracy, accuracy including partial, overconfidence (HIGH confidence but INCORRECT), review coverage, and a per-category breakdown, always split by `llm_mode`. Only LIVE rows measure a real model. To turn reviewed incidents into a regression set:

```bash
python -m api.cli export-labelled --out labelled.jsonl   # one JSON line per reviewed incident
```

Each line holds the agent's prediction (category, confidence, root cause, class, rerun safety), the engineer's label and actual root cause, and an evidence summary (category, signal, description, reliability; no raw log values).

Latest MOCK run: 30/30 scenarios as expected, all four "must be 0" counts at 0, and remediation-class accuracy 1.0. Root-cause accuracy is 0.97 and recovery rate 0.75: three dispatches are designed to fail (S06 twice, S07b). Solution-card scenarios also check the card's fix type, that every step cites evidence, that no text asks for a secret, and whether a suggested change is shown or withheld.

## Installation

Requires Python 3.11+ (developed on 3.12).

```bash
python -m venv .venv && . .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                              # safe defaults
```

Dependencies: pydantic, sqlparse, python-dotenv, httpx, fastapi, uvicorn, anthropic, openai, sqlalchemy, psycopg (PostgreSQL), streamlit, pytest. **No `apache-airflow` dependency**: Airflow is reached only over REST.

**Windows Application Control.** If importing SQLAlchemy fails with `DLL load failed while importing _result_cy: An Application Control policy has blocked this file`, reinstall it as pure Python. Behaviour is identical, just slower:
```powershell
$env:DISABLE_SQLALCHEMY_CEXT = "1"
pip install --force-reinstall --no-deps --no-binary sqlalchemy "sqlalchemy==2.1.4"
```

**Smart App Control can block a driver DLL without any change on your machine.** On Windows 11 with Smart App
Control on (policy `VerifiedAndReputableDesktop`), an unsigned DLL is allowed or blocked by its cloud reputation, so
the answer can change from one day to the next while nothing local changes: no update, reboot, policy file or venv
change. Seen here on 2026-10-22: psycopg's bundled `psycopg_binary.libs\libcrypto-3-x64-*.dll` was refused
(`DLL load failed while importing pq: An Application Control policy has blocked this file`), and loaded again four
days later. The Code Integrity log (`Microsoft-Windows-CodeIntegrity/Operational`, events 3077 and 3033) names the
file and the policy. If it happens, run the PostgreSQL tests inside a Linux container instead; SQLite and the
in-memory store are not affected.

## Where rate limits are counted

Most rate-limit counters live in the memory of the API process, not in the database. Several API processes each
keep their own count, and a restart starts every count from zero, so a limit holds per process and per process
lifetime only.

| Limit | Counted in |
|---|---|
| `LOGIN_ATTEMPTS_PER_MINUTE`, `FAILED_RUNS_PER_MINUTE` | API process memory |
| `WRITE_CHECKS_PER_HOUR` (write-access check) | API process memory |
| `CONNECT_CHECKS_PER_PRINCIPAL_PER_10_MINUTES`, `CONNECTION_TESTS_PER_CONNECTION_PER_HOUR`, `CONNECT_CHECKS_PER_HOST_PER_HOUR`, `CONNECT_CHECKS_PER_HOUR` | API process memory |
| `HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR` and one request per principal per pipeline per hour | API process memory |
| `FAILED_SIGN_INS_PER_MINUTE` (failed sign-ins, all clients together) | API process memory |
| Password lockout (failed attempts, locked until) | the database: kept across restarts and shared by processes |
| `MAX_ACTIONS_PER_DAG_PER_HOUR`, `MAX_HEALING_CYCLES` | the database (counted from stored plans and incidents): kept and shared |

## Environment variables

All variables are listed in `.env.example` with safe defaults.

| Variable | Default | Meaning |
|---|---|---|
| `DEMO_MODE` | `true` | Demo principals and data allowed; in-process fake Airflow when no Airflow URL is set |
| `AUTH_PROVIDER` | `demo` | `demo` or `token`. `demo` is refused with LIVE or `DEMO_MODE=false`. |
| `HEALING_ENABLED` | `false` | Global healing switch |
| `HEALING_EXECUTION_MODE` | `DRY_RUN` | `DRY_RUN` or `LIVE` |
| `MAX_HEALING_CYCLES` | `2` | Healing executions per incident before escalating |
| `APPROVAL_TTL_MINUTES` | `60` | Approval validity, checked at execution time |
| `IDEMPOTENCY_DECLARATION_DAYS` | `90` | An owner idempotency declaration expires this long after it was made or re-confirmed (SPEC F1) |
| `CHECK_DECLARATION_DAYS` | `90` | A declared check task expires this long after it was made or re-confirmed (SPEC L9a) |
| `SEND_CODE_EXCERPT_TO_LLM` | `false` | Send the scrubbed DAG-file excerpt to the model (SPEC Part H), and only for a connection whose AI use is allowed; people always see it |
| `LLM_CONSENT_WITHOUT_CONNECTION` | `false` | May incidents of pipelines registered without an Airflow connection be sent to a real model. Pipelines on a connection follow that connection's own AI-use consent instead (off by default; a HUMAN ADMIN sets it on Connect a platform) |
| `SESSION_TTL_MINUTES` | `480` | UI password sign-in session lifetime (token auth only) |
| `LOGIN_ATTEMPTS_PER_MINUTE` | `10` | Password sign-in attempts per client per minute; more get HTTP 429. Without a reverse proxy in front of the UI, every browser signs in through the UI server's own address and shares this one budget, so one person's wrong passwords can hold everyone back for the rest of the minute: put a listed proxy in front for more than a few users |
| `HIGH_RISK_APPROVALS` | `2` | Distinct approvers for HIGH risk |
| `MAX_TASKS_CLEARED` | `25` | Upper bound on the enumerated list |
| `MAX_ACTIONS_PER_DAG_PER_HOUR` | `2` | Rate limit; counts DRY_RUN executions too |
| `VERIFY_POLL_SECONDS`, `VERIFY_TIMEOUT_SECONDS` | `10`, `600` | Verification polling |
| `RECONCILE_ATTEMPTS`, `RECONCILE_INTERVAL_SECONDS` | `3`, `5` | Reconciliation after an uncertain dispatch |
| `AIRFLOW_API_BASE_URL`, `AIRFLOW_API_VERSION` | (empty), `v1` | Real Airflow: `v1` for Airflow 2.x, `v2` for Airflow 3.x (token auth only); both verified live, see [docs/airflow_compat.md](docs/airflow_compat.md) |
| `AIRFLOW_READ_USERNAME/PASSWORD/TOKEN` | (empty) | Read client (Viewer) |
| `AIRFLOW_WRITE_USERNAME/PASSWORD/TOKEN` | (empty) | Action client for the env-configured Airflow, DRY_RUN and DEMO_MODE only. LIVE refuses to start while any is set: it uses each connection's own write credentials |
| `LLM_PROVIDER` | `auto` | `auto`: Anthropic if `ANTHROPIC_API_KEY` is set, else OpenAI if `OPENAI_API_KEY` is set, else MOCK. `anthropic` / `openai` force one (startup fails if its key is missing) |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_MODEL` | (empty), `claude-opus-5-5` | No key, or no `ALLOW_LIVE_LLM=true`, means `llm_mode=MOCK` |
| `ALLOW_LIVE_LLM` | `false` | Explicit opt-in for real (billed) LLM calls; see [Cost guardrails](#cost-guardrails) |
| `LLM_MAX_CALLS`, `LLM_MAX_COST_USD` | (empty) | Required with `ALLOW_LIVE_LLM=true`: hard caps per API process |
| `LLM_PRICE_INPUT_PER_MTOK`, `LLM_PRICE_OUTPUT_PER_MTOK` | (empty) | Required with `ALLOW_LIVE_LLM=true`: your prices, USD per million tokens |
| `LLM_MAX_OUTPUT_TOKENS` | `4000` | Output allowance per call, reserved in full against the cost cap |
| `OPENAI_API_KEY`, `OPENAI_MODEL` | (empty), (none) | `OPENAI_MODEL` is required whenever the OpenAI provider is used; there is no default model name |
| `ANTHROPIC_FALLBACKS` | on | `off` disables server-side refusal fallbacks |
| `WEBHOOK_SECRET` | (empty) | HMAC secret for `/webhooks/failure` |
| `DEPLOYMENT_CUSTOMER_ID` | (empty) | Required outside DEMO_MODE: the one customer this deployment serves. Recorded in the database; the server refuses a database recorded for another customer ([Deployment model](#deployment-model)) |
| `SECRETS_ENCRYPTION_KEY` | (empty) | Fernet key for stored connection credentials (`python -m api.cli generate-secrets-key`); it also keys the credential fingerprint. Required in LIVE. Without it only listed `env:` references are accepted |
| `WRITE_CHECKS_PER_HOUR` | `6` | Write-access checks per connection per hour (LIVE); more get HTTP 429 and send nothing |
| `WRITE_CHECK_MAX_AGE_HOURS` | `24` | A verified write-access check counts this long |
| `HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR` | `3` | Healing setup requests per pipeline per hour, across all principals (also one per principal per pipeline per hour); 429 beyond |
| `CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS`, `CONNECT_CHECK_DEADLINE_SECONDS` | `5`, `12` | Connect's read-credential check: the limit for each request, and for the whole check |
| `CONNECT_CHECKS_PER_PRINCIPAL_PER_10_MINUTES` | `10` | Read-credential checks (Connect, read replacement, Test) per person per 10 minutes; 429 beyond |
| `CONNECTION_TESTS_PER_CONNECTION_PER_HOUR` | `6` | Tests of one connection per hour, across everyone; 429 beyond |
| `CONNECT_CHECKS_PER_HOST_PER_HOUR` | `20` | Read-credential checks against one Airflow host and port per hour, across everyone; 429 beyond |
| `CONNECT_CHECKS_PER_HOUR` | `60` | Read-credential checks on the whole server per hour; 429 beyond |
| `FAILED_SIGN_INS_PER_MINUTE` | `300` | Failed sign-ins per minute from every client together (API process memory). Beyond it every sign-in gets 429 until the minute has passed, and a `SIGN_IN_FLOOD` security event is logged and audited. A brake on guessing at scale, not a protection for availability: anyone sending enough wrong passwords can block everyone's sign-ins for a minute |
| `RETENTION_DAYS` | `180` | How long a closed (RESOLVED or SUPERSEDED) incident keeps its evidence, log and DAG-code excerpts, and report and Solution card text. `0` = never purge; a negative value stops startup. The purge runs only when the operator runs it ([Data lifecycle](#data-lifecycle)) |
| `TRUSTED_UI_SERVERS` | (empty) | The agent's own UI servers (IPs or CIDR ranges). From these, a sign-in may carry exactly one forwarded browser address in `X-Forwarded-For`; anything else is rejected, the server's own address is used, and the audit says why. No entry may overlap `TRUSTED_PROXIES`; the same refusals apply (`*`, catch-all ranges) |
| `TRUSTED_PROXIES` | (empty) | Reverse proxies in front of the API (IPs or CIDR ranges). The client address for login rate limits and the login audit is the TCP peer; only when the peer is listed is `X-Forwarded-For` read, taking its right-most address that is not a listed proxy. Empty: the header is ignored. `*` and catch-all ranges (`0.0.0.0/0`, `::/0`) refuse startup |
| `CREDENTIAL_ENV_READ_NAMES` | (empty) | `env:` names a read credential may reference: exact names or `PREFIX_*` (prefix of at least 4 characters). Server settings are always refused. Keep empty when hosting for a customer |
| `CREDENTIAL_ENV_WRITE_NAMES` | (empty) | The same, for write credentials. A name may not be on both lists |
| `AIRFLOW_ALLOWED_HOSTS` | (empty) | Comma-separated hosts that may resolve to private addresses (loopback also needs DEMO_MODE) |
| `FAILED_RUNS_PER_MINUTE` | 12 | Failed-runs listings per person and connection per minute |
| `DATABASE_URL` | `sqlite:///./triage.db` | SQLAlchemy URL. PostgreSQL: `postgresql://user:password@localhost:5432/dbname` (uses psycopg 3) |
| `MAX_LOG_BYTES`, `MAX_EVIDENCE_BYTES`, `MAX_LLM_INPUT_TOKENS` | `200000`, `50000`, `50000` | Size limits |
| `NOTIFY_SLACK_WEBHOOK_URL`, `NOTIFY_SMTP_*`, `NOTIFY_EMAIL_FROM/TO` | (empty) | Extra notification channels; console is always on |
| `UI_BASE_URL`, `TRIAGE_API_URL` | `http://localhost:8501`, `http://localhost:8000` | Notification links and the UI's API location |
| `FAKE_AIRFLOW_SCENARIO` | `hero_transient_network` | DEMO MODE fake Airflow scenario |
| `POLLER_ENABLED`, `POLL_INTERVAL_SECONDS` | `true`, `60` | Read-only failure poller (SPEC Z11.2) |
| `POLL_LOOKBACK_HOURS`, `POLL_MAX_NEW_RUNS` | `24`, `20` | Failed tasks looked at, and failed runs read per connection per check |
| `AUTO_REGISTER_PIPELINES`, `AUTO_REGISTER_MINUTES` | `true`, `60` | Register every DAG a connection can see, every answer "Don't know", healing off (SPEC Z11.1); `0` minutes = only when a connection is saved |
| `RECHECK_AUTO_MINUTES`, `RECHECK_AUTO_FOR_MINUTES` | off, `1440` | Optional read-only automatic Re-check of attested fixes, every N minutes for at most this long after the attestation; never executes anything |
| `WAIT_RECHECK_MINUTES`, `WAIT_RECHECK_FOR_HOURS` | `10`, `24` | Waiting for the cause to clear (SPEC Z4.1): a rerun held back only by an overlapping run, an upstream task or a temporary problem waits in `AWAITING_CAUSE_CLEARED`, re-checked read-only every N minutes (`0` = only when someone clicks Re-check) for at most this many hours from when it first started waiting. Cleared: diagnosed again, and any plan needs its own approval. Not cleared in time: back to a person. Never executes anything |

## Running locally

```bash
python -m uvicorn api.main:app --port 8000 --no-proxy-headers             # API (validated at startup)
FORWARDED_ALLOW_IPS= TRIAGE_API_URL=http://localhost:8000 python -m streamlit run frontend/streamlit_app.py   # UI on :8501
python -m api.cli bootstrap-admin --id admin   # token auth: the first HUMAN ADMIN (prompts for a password)
# then sign in to the UI as admin and add people on the Users page
python -m api.cli create-principal --id robot --type SERVICE --roles VIEWER   # SERVICE principals: CLI only
docker compose up --build                                                 # or both, in containers
```

**Render (read-only monitoring).** `render.yaml` is a Render Blueprint for a public deployment that diagnoses real
failures and never changes a pipeline: DEMO_MODE off, password sign-in (`AUTH_PROVIDER=token`), healing off, DRY_RUN,
MOCK LLM, Render Postgres. The steps, costs and limits are in [docs/deploy_render.md](docs/deploy_render.md).

**Docker.** `docker compose up --build` publishes the API and UI on `127.0.0.1:8000` and `127.0.0.1:8501` only:
with `AUTH_PROVIDER=demo` identity is a plain header, so the demo must never be reachable from the network. The
containers do **not** read `.env` (which may hold real LLM keys); they always start in DEMO MODE with the MOCK LLM,
DRY_RUN and SQLite in a volume. To change settings in the containers deliberately, put them in `.env.compose`
(gitignored). `docker compose --profile demo up --build` also starts FAKE AIRFLOW (DEMO) as its own service; on
Connect a platform use the URL `http://fake-airflow:8081`, username `env:DEMO_AIRFLOW_USERNAME` and password
`env:DEMO_AIRFLOW_PASSWORD` (placeholder values set in the compose file; `fake-airflow` is the only host on the
SSRF allowlist). For *Write access for healing* use `env:DEMO_WRITER_USERNAME` and
`env:DEMO_WRITER_PASSWORD`: write access that reuses the read account (the same references, the same username
or the same token) is refused when you save it, and so is a reference that is not set on the server.
The plain URL `http://fake-airflow` (no port) is the API's built-in in-process fake.

**"Not Found" on a page / version warning.** `/health` reports the API build (`api_version`), and the UI warns when it differs from the build it expects. A page saying the API "has no route" means an older API process is still answering on `TRIAGE_API_URL`: stop it and start the API again from this code. Use `python -m uvicorn` and `python -m streamlit`: they keep working if the virtual environment folder is moved, while the `uvicorn.exe` / `streamlit.exe` launchers keep the path they were installed with.

**DEMO CLOCK.** With the in-process fake Airflow, the API runs on a labeled DEMO CLOCK so the fixture timestamps line up. It starts at the demo scenario's "now" and advances in real time.

**Airflow failure callback.** `demo/airflow_callback/on_failure_callback.py` is a documented `on_failure_callback` that sends signed webhooks. Add it to your DAGs yourself; it is never installed automatically.

**Automatic registration and continuous monitoring (SPEC Z11).** Both are on by default and only read Airflow.
- *Registration.* Right after a connection is saved, and every `AUTO_REGISTER_MINUTES`, every DAG its read account can see that is not registered yet is registered: every task answer "Don't know", healing off, no allowed actions, no approvers. Such a pipeline is diagnosed and guided, never healed, until someone answers the four questions on Connect a platform and an admin sets healing up. An existing registration is never changed, a DAG registered from another connection is skipped, and nothing is unregistered. Each registration is audited as SYSTEM; no notice is sent.
- *Monitoring.* Every `POLL_INTERVAL_SECONDS`, per connection, one GET lists failed task instances across all DAGs started in the last `POLL_LOOKBACK_HOURS`; each new failed run of a registered pipeline is read once (at most `POLL_MAX_NEW_RUNS` per check) and, when the run has failed, diagnosed exactly as a webhook would. A run still running is read again at the next check. Incident deduplication makes a repeated sighting a no-op. Overview and `GET /monitoring` show the last check per connection.
- *Suggested answers.* Connect a platform pre-fills "Writes nothing", "Safe to run twice: yes" and "Remembers nothing" for sensors, SQL check operators and `EmptyOperator`, with the reason. Nothing else is suggested, "Two runs at once?" never is, and a saved answer is always shown instead. A suggestion counts only when a person saves the answers; the audit records which saved answers had been suggested.

### Using PostgreSQL instead of SQLite

1. Create an empty database (pgAdmin, or `createdb triage`), and a login that owns it.
2. Set `DATABASE_URL=postgresql://<user>:<password>@localhost:5432/triage` in `.env`.
3. Check the connection (the password is never printed); this also creates the tables:
   ```bash
   python -m api.cli db-check
   ```
4. Optionally bring your existing SQLite data across (principals, passwords, incidents, plans, approvals and the audit chain, all copied verbatim). The target must be empty, and the copy is one transaction: it either all arrives or nothing does.
   ```bash
   python -m api.cli copy-db --from sqlite:///./triage.db
   ```
5. Restart the API. `triage.db` is left untouched as a backup.

To run the PostgreSQL tests (they work in a throwaway schema that is dropped afterwards), set `TEST_POSTGRES_URL` to the same kind of URL and run `pytest tests/integration/test_database_portability.py`.

## Running tests

```bash
pytest                                        # whole suite (about 5-7 minutes; starts real API and UI processes)
pytest tests/architecture tests/security      # boundaries, auth matrix, webhook, injection, PII and secrets end to end
pytest tests/remediation/test_invariants.py   # one named test per healing invariant I1–I18
pytest tests/eval                             # every Part R scenario, the evaluation metrics, all demos
```

On a laptop, keep the machine awake for the whole suite run: standby or sleep pauses the tests (the per-test timeout counts running time only), and a test that passed its timeout only because the machine slept is reported as `TEST PAUSED`, not as a hang (the note never changes a test's result or the exit code).

## Deployment model

One deployment serves one customer (SPEC A8). Deployments share no database, encryption key, secrets, notification
channels or principals. A hosted product that serves several customers from one deployment is out of scope.

Within one deployment, users are separated only by role (VIEWER, ENGINEER, APPROVER, ADMIN), not by ownership: every
principal can see every connection, pipeline and incident of that deployment, and any ENGINEER can use any of its
connections. Connections, pipelines and incidents have no owner.

- `DEPLOYMENT_CUSTOMER_ID` names the customer. It is required outside DEMO_MODE: 1 to 64 ASCII letters, digits, `.`,
  `_` or `-`, starting with a letter or digit. The database records it at its first start, and the audit chain
  records it as `DEPLOYMENT_BOUND`.
- The server refuses to start on a database recorded for another customer. A DEMO_MODE database without an id is
  recorded as `demo`, so it can never later be served to a customer. This check prevents mistakes, such as pointing
  one customer's deployment at another customer's database. It does not prevent attacks: someone with server access
  can change the database or the environment. The id is used for nothing else.
- A pipeline belongs to the Airflow connection it was imported from. Importing the same DAG id from another
  connection (staging and production often share DAG ids) is refused with 409 and changes nothing.
- Server access cannot be technically excluded. Every principal change, from the API or the CLI, is audited. In
  particular, an operator of a self-hosted deployment with CLI access can give themselves the APPROVER role and add
  themselves to approver_ids: that is audited and visible to the customer's admin, but not prevented.

### Who does what

Five roles (SPEC A8). The agent enforces the ones it can see (roles, approver lists, audit); the rest is the
customer's and the operator's own practice.

| Who | Does | Never |
|---|---|---|
| **Operator** (runs the server) | Hosting, HTTPS, environment variables (including `HEALING_ENABLED`, `HEALING_EXECUTION_MODE` and `DEMO_MODE`), backups, upgrades, and creating principals with the CLI at the customer's request (first `bootstrap-admin`, then SERVICE principals) | Approves anything: the operator approves nothing, is never listed in any approver_ids and holds no APPROVER role in a customer deployment |
| **Customer's Airflow admin** | Creates the read account (Viewer) and the write account (the narrowest role that can clear task instances, see [Airflow least-privilege roles](#airflow-least-privilege-roles)); restricts the write account to the onboarded DAGs where Airflow allows it; rotates both; watches Airflow's own audit log for any action by the write account other than clearing task instances | Gives the write account to anyone or anything but the agent |
| **Customer engineer** (ENGINEER) | Connects Airflow with the read account, imports pipelines and answers the onboarding questions, diagnoses, attests manual fixes, and may ask for healing to be set up | Saves write access or turns healing on |
| **Customer admin** (HUMAN ADMIN) | Saves the write account, allows AI use per connection, turns healing on per pipeline, sets allowed actions and approver_ids, manages people on the Users page, halts healing | Approves because of the ADMIN role: the ADMIN role does not allow approving |
| **Customer approvers** (HUMAN APPROVER listed in the pipeline's approver_ids) | The only people who may approve a plan for that pipeline | Approve a plan of a pipeline that does not list them, or one diagnosed before they were listed |

**Who is accountable for a clear.** Each executed clear is the responsibility of the approver(s) whose approval it
consumed. The agent's audit log names them (`APPROVAL_GRANTED`, `EXECUTION_DISPATCHED`, with the plan hash, the
connection and the credential version); Airflow's own log names the write account, never the approver.

### Hosting it

The API and the UI listen on `127.0.0.1` only until all of this is done. Then put an HTTPS reverse proxy in front and
expose that, never the ports themselves.

1. **Mode.** `DEMO_MODE=false`, `AUTH_PROVIDER=token`, `DEPLOYMENT_CUSTOMER_ID` set. Outside DEMO_MODE the server
   does not serve `/docs`, `/redoc` or `/openapi.json`, and demo identities cannot exist. Create the first admin with
   `python -m api.cli bootstrap-admin --id <customer admin>`.
2. **Bind locally.** `python -m uvicorn api.main:app --host 127.0.0.1 --port 8000 --no-proxy-headers` and
   `FORWARDED_ALLOW_IPS= streamlit run frontend/streamlit_app.py --server.address 127.0.0.1 --server.port 8501`
   (Streamlit listens on every interface unless told otherwise). `--no-proxy-headers` and the empty
   `FORWARDED_ALLOW_IPS` switch off uvicorn's own `X-Forwarded-For` handling, which is on by default and trusts
   127.0.0.1: without them a process on the same machine can choose its own address for the sign-in limit
   (checked in [docs/ui_signin_proxy_check.md](docs/ui_signin_proxy_check.md)). Only `TRUSTED_PROXIES` decides. In Docker, publish both on `127.0.0.1` only, as
   `docker-compose.yml` does.
3. **HTTPS at the proxy.** The proxy terminates TLS with a real certificate and forwards to `127.0.0.1`. People need
   only the UI. Expose the API too only if something outside the server calls it (Airflow's `on_failure_callback`
   webhook, automation with SERVICE tokens), on its own host name, with HTTPS.
4. **`TRUSTED_PROXIES`.** List the proxy's own address, and nothing broader. The API then counts and audits sign-ins
   by the right-most `X-Forwarded-For` address the proxy added; a client cannot choose its own address by sending
   the header itself. Leave it empty when nothing sits in front of the API. Set the same value for the UI process,
   so the UI knows which proxy it sits behind.
5. **`TRUSTED_UI_SERVERS`** (on the API). List the UI server's own address, and nothing broader. The UI then
   forwards each person's browser address to the API (exactly one address, read from the `X-Forwarded-For` its
   proxy appended), so sign-ins through the UI are counted and audited per browser instead of all under the UI
   server's address. No address may be in both lists; startup refuses an overlap.
6. **`UI_BASE_URL`** is the public `https://` address of the UI, so notification links point to it.
7. **Secrets.** `SECRETS_ENCRYPTION_KEY`, `WEBHOOK_SECRET` and any LLM key come from the host's secret store or a
   `.env` readable only by the service account, never from the repository.

```nginx
# UI: Streamlit needs WebSocket upgrades
server {
    listen 443 ssl;
    server_name triage.example.com;
    ssl_certificate     /etc/ssl/triage.example.com.pem;
    ssl_certificate_key /etc/ssl/triage.example.com.key;
    client_max_body_size 1m;       # the UI has no file uploads
    client_body_timeout  15s;
    location / {
        proxy_pass http://127.0.0.1:8501;
        proxy_http_version 1.1;
        proxy_set_header Upgrade $http_upgrade;
        proxy_set_header Connection "upgrade";
        proxy_set_header Host $host;
        # append the client's address on the right; never replace what arrived
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_connect_timeout 5s;
        proxy_read_timeout 3600s;  # the WebSocket stays open while the page is open
        proxy_no_cache 1;
        proxy_cache_bypass 1;
    }
}
# API: only if something outside this server must call it (webhook, SERVICE tokens)
server {
    listen 443 ssl;
    server_name triage-api.example.com;
    ssl_certificate     /etc/ssl/triage-api.example.com.pem;
    ssl_certificate_key /etc/ssl/triage-api.example.com.key;
    client_max_body_size 1m;       # failure payloads and evidence are cut to 200,000 bytes by the server anyway
    client_body_timeout  15s;
    location / {
        proxy_pass http://127.0.0.1:8000;
        proxy_set_header Host $host;
        # append the client's address on the right; never replace what arrived
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_connect_timeout 5s;
        proxy_send_timeout    30s;
        proxy_read_timeout    120s;  # a diagnosis reads Airflow and may call the model
        # API responses carry incidents, plans and audit trails: never cache them
        proxy_no_cache 1;
        proxy_cache_bypass 1;
        add_header Cache-Control "no-store" always;
    }
}
```

With nginx on the same machine, `TRUSTED_PROXIES=127.0.0.1`.

**Sign-ins through the UI.** The UI signs people in by calling the API from the UI server. With
`TRUSTED_UI_SERVERS` listing that server, the API takes the one browser address the UI forwards; without it, every UI
sign-in counts under the UI server's address. The forwarded address is used only for the per-client sign-in limit
and the sign-in audit, never for anything else. Addresses are normalized; an IPv6 browser counts as its /64 for the
limit (deliberately coarse), while the audit records the full address and which rule matched (`via`: `ui_server`,
`proxy` or `direct`). The per-account lock (5 wrong passwords, 15 minutes) applies whatever address is used.
`FAILED_SIGN_INS_PER_MINUTE` (default 300) refuses every sign-in for the rest of the minute once that many have
failed across all clients: a brake on guessing at scale, not a protection for availability, because it can be used
to block everyone's sign-ins. A reverse proxy's own rate limit is the place to protect availability.

The local stack (`docker-compose.yml`) gives the UI container the fixed address `172.30.57.10` on a pinned subnet
(`172.30.57.0/28`) and lists that one address in `TRUSTED_UI_SERVERS`. A less strict alternative is to list the
whole subnet instead: simpler, but then every container on that network (the API itself, FAKE AIRFLOW) could also
forward an address.

**Rerun the proxy check on any Streamlit upgrade.** What the UI receives behind nginx was checked on Streamlit
1.65.0 and recorded in [docs/ui_signin_proxy_check.md](docs/ui_signin_proxy_check.md). The UI's forwarding depends
on it (which headers survive, and which address Streamlit reports), so repeat that check before upgrading Streamlit.

**Before exposing anything beyond 127.0.0.1:**
- [ ] `DEMO_MODE=false`, `AUTH_PROVIDER=token`, `DEPLOYMENT_CUSTOMER_ID` set, and the server starts.
- [ ] `https://<ui host>/` works; `http://` redirects or is closed; ports 8000 and 8501 cannot be reached from another
  machine.
- [ ] `/docs` returns 404 through the proxy.
- [ ] `TRUSTED_PROXIES` lists only the proxy.
- [ ] The first admin can sign in, and has created the other people on the Users page.
- [ ] The full test suite and the [local live run](#validating-against-a-real-airflow) pass on this version.

## Data lifecycle

### Retention

An incident is **closed** when it is RESOLVED or SUPERSEDED, the two states nothing leaves. Every other state,
ESCALATED, MANUAL_FIX_REQUIRED and NO_ACTION_REQUIRED included, is open, and an open incident is never purged.

`RETENTION_DAYS` (default 180; `0` = never) is how long a closed incident keeps its text. The purge is a command the
operator runs; the server never purges by itself:

```
python -m api.cli purge --dry-run   # list the incidents and counts that would be purged; changes nothing
python -m api.cli purge --apply     # purge them, and record RETENTION_PURGED in the audit log
```

Schedule `--apply` once a day, for example with cron (`15 3 * * * cd /srv/triage && .venv/bin/python -m api.cli purge --apply`)
or Windows Task Scheduler (same command, daily). It prints incident ids and counts only, never evidence text.

For each incident closed longer than `RETENTION_DAYS`:

- every evidence item becomes a tombstone: its description, value, signals and metadata are removed; its id,
  category, source, times, reliability and provenance stay, with the item's original digest. The Evidence Explorer
  then shows it as **PURGED** (the kept digest matches the one recorded when it was stored) or MISMATCH (it does
  not, for example because the item had been edited in the database before the purge);
- the failure's error message and stack trace are removed;
- the free text of its reports and Solution cards (root cause, hypotheses, suggested fix, impact, notes, limitations,
  headline, steps, the DAG-code excerpt) becomes "removed after N days (retention)". Ids, pipeline, task, run,
  category, confidence levels, remediation class, rerun safety, states and times stay, so Reports and Diagnosis
  Quality keep working.

Never purged: the audit log (its payloads stay as written, and `GET /audit/verify` still verifies the chain), plans,
approvals, executions and feedback. Notifications are not stored in the database, so there is no notice text to
purge; what reached Slack or email is kept by those services under their own rules.

### Deleting a connection

`DELETE /airflow-connections/{id}` (HUMAN ADMIN only, audited as `CONNECTION_DELETED`), or the **Delete a connection**
card on Connect a platform, shown only to a HUMAN ADMIN: it lists what will happen (the pipelines unregistered, the
plans blocked), needs the connection's exact name typed, and is disabled while a recovery is in flight. In one
transaction:

- the read and write credentials, the credential fingerprint and the write-access check are wiped;
- the connection's LLM consent is removed;
- its name, base URL and web URL are blanked; the row keeps only its id and a deleted marker, so the id is never
  reused and nothing can be saved to it;
- its pipelines are unregistered, together with their idempotency and check-task declarations (their history stays
  in the audit log), so a later import starts from nothing;
- every unexecuted plan of those pipelines is BLOCKED ("connection deleted").

It is refused with 409 while any plan of its pipelines is QUEUED, RUNNING or UNCERTAIN: reconciliation still needs
the read credentials. Nothing is sent to Airflow. The incidents stay readable until retention purges their text, and
an engineer or admin can still close them (closing sends nothing to Airflow); every other action on them (fix
applied, re-check, approve, Diagnose again) is refused, because the Airflow they belong to is gone.

To delete a whole customer, delete the deployment's database: one deployment serves one customer
([Deployment model](#deployment-model)).

### Backup

```
python -m api.cli backup /backups/triage-2026-10-29.db
```

- **SQLite:** a consistent copy through SQLite's online backup (safe while the server runs), plus
  `/backups/triage-2026-10-29.db.manifest.json` with the schema version, `DEPLOYMENT_CUSTOMER_ID`, the time, each
  table's row count and the file's SHA-256. An existing file is never overwritten.
- **PostgreSQL:** the command refuses; use `pg_dump --format=custom --file=<file> <database>` (and `pg_restore` into
  an empty database). The server's own startup checks still refuse a database at another schema version or of another
  customer.
- Credentials stay encrypted in the backup. `SECRETS_ENCRYPTION_KEY` is an environment value and is never in the
  backup or its manifest, so a backup is useless without it: keep the key safe and separate from the backups.

### Restore

```
python -m api.cli restore /backups/triage-2026-10-29.db
```

Copies a backup into `DATABASE_URL` (SQLite or PostgreSQL), which must be empty: a new database the server has
created but not yet used. It never merges. It is refused, and the target left unchanged, when:

- the backup file or its `.manifest.json` is missing, or the file's SHA-256 differs from the manifest's;
- the schema version is not this build's (restore with the matching build);
- the customer in the manifest, in the backup file, or already bound to the target differs from this server's
  `DEPLOYMENT_CUSTOMER_ID`;
- the target is not empty.

Afterwards it verifies the restored audit chain and prints the row counts and the result. A broken chain is
reported (exit code 1) for you to investigate; the rows stay as they were in the backup.

## Database schema versions

The database records its schema version and its customer in a `schema_version` table (SPEC B6). A new, empty
database is created at the current version. The server, and every `python -m api.cli` command, refuses to work on a
database at another version, with a message that names both versions and what to do. They never create, alter,
migrate, empty or delete anything in an existing database. `python -m api.cli db-check` shows the version and the
customer.

To continue after a refusal, either:
- start with a new, empty database (point `DATABASE_URL` at it; the old one is kept and nothing in it is migrated), or
- stop the server, back up the database, run the statements below for each step from the database's version to the
  current one, and start again. On the first start after an upgrade, the server appends `DEPLOYMENT_BOUND` to the
  audit chain; earlier events are never rewritten.

The statements work on SQLite and PostgreSQL. Replace `<DEPLOYMENT_CUSTOMER_ID>` with this deployment's id and
`<NOW>` with the current time in ISO 8601 (for example `2026-10-21T09:00:00+00:00`).

**From version 0 to 1** (a database created before schema versions existed). These statements add only the version
table and assume the rest of the database matches this build. If the server or `db-check` then reports a database
error, start with a new database instead.

```sql
CREATE TABLE schema_version (
    id INTEGER NOT NULL PRIMARY KEY,
    version INTEGER NOT NULL,
    customer_id VARCHAR(64) NOT NULL,
    created_at VARCHAR(40) NOT NULL
);
INSERT INTO schema_version (id, version, customer_id, created_at) VALUES (1, 1, '<DEPLOYMENT_CUSTOMER_ID>', '<NOW>');
```

**From version 1 to 2** (credential versions and write-access checks of Airflow connections, SPEC B4). Connections
stored before this step start at credential version 0 with write access not verified: in LIVE, press **Test write
access** on each connection before approving a plan.

```sql
CREATE TABLE airflow_connection_credentials (
    connection_id VARCHAR(32) NOT NULL PRIMARY KEY,
    data JSON NOT NULL
);
UPDATE schema_version SET version = 2 WHERE id = 1;
```

**From version 2 to 3** (who created each principal and who gave it each role, SPEC L5). Principals that existed
before this step count as created and granted by the operator with the CLI.

```sql
CREATE TABLE principal_grants (
    principal_id VARCHAR(128) NOT NULL PRIMARY KEY,
    data JSON NOT NULL
);
UPDATE schema_version SET version = 3 WHERE id = 1;
```

**From version 3 to 4** (one-time passwords from the Users page, SPEC Part O). Passwords set before this step are
ordinary passwords: nobody is asked to change theirs.

```sql
CREATE TABLE password_must_change (
    principal_id VARCHAR(128) NOT NULL PRIMARY KEY REFERENCES principals (principal_id),
    set_at VARCHAR(40) NOT NULL
);
UPDATE schema_version SET version = 4 WHERE id = 1;
```

**From version 4 to 5** (connections to any platform, SPEC Z3.2). Connections stored before this step are Airflow
connections; nothing else about them changes.

```sql
ALTER TABLE airflow_connections ADD COLUMN platform VARCHAR(32) NOT NULL DEFAULT 'airflow';
UPDATE schema_version SET version = 5 WHERE id = 1;
```

## Adding a new platform

The core stays untouched; the ExamplePlatform test proves this with checksums.

1. **Read side:** add `adapters/<platform>/` with a `PipelineAdapter` subclass that does three things:
   - implements `read_capabilities()` and `normalize_failure()`;
   - implements the read methods the platform supports, returning `ReadResult` with `EvidenceItem`s built by `adapters.base.evidence.build_evidence` so provenance is complete;
   - optionally implements `get_run_snapshot()` (needed for deterministic action selection) and `recent_failures()` (for the poller).
   
   Describe facts through the platform-neutral metadata conventions in `core/evidence/conventions.py`, such as `concurrency`, `cause_cleared_candidate` with `cause_cleared_for`, and `observed_task_states`. Don't add platform checks to `core`.
2. **Write side (optional):** add `actions/<platform>_actions.py` with a `RemediationExecutor` that declares its `action_capabilities()` and implements `dispatch(plan)`. Dispatch must act only on `plan.task_instances_to_clear`, never retry, and report `ambiguous` and `sent` honestly. Then add it to the import-boundary allowlist for platform HTTP.
3. **Wiring:** add a `PlatformDriver` to `api/platforms.py` (SPEC Z3.2). It checks read credentials with read-only requests, builds the adapter and the executor for a connection, and runs a write-access check that changes nothing: the platform's own no-change preview, or a read-only check of the platform's permission record. Without either, write access stays "not verified" and nothing on that connection can be approved. Every credential rule (separate identities, versions, fingerprints, rotation) is shared code and applies unchanged. A read client that must read through POST lists those endpoints in `read_only_posts` and enforces them with `adapters.base.read_only.read_only_guard`; every other non-GET request is refused. Connections of that platform then use it, and `GET /capabilities/{id}` shows what it can do.
4. **Tests:** contract tests against recorded API responses, plus the architecture tests, which must still pass unchanged.

**Databricks Jobs (Phase 3, built, not yet verified live).** `adapters/databricks/` reads the Jobs API 2.2 with GET only:
a job is the pipeline, a job run the execution, a `task_key` the task. `actions/databricks_actions.py` repairs the
failed job run in place (`POST /api/2.2/jobs/runs/repair`) with exactly the approved task keys and the run's latest
repair id. It first reads the run as the write identity and repairs nothing unless the failed task runs still equal
the approved list. It never starts a new run, cancels or deletes anything, or changes a job or its permissions. Write
access is verified by reading the write identity's permission on the job (CAN MANAGE RUN or higher); Databricks has
no no-change preview of a repair. Two limits:
- a Databricks run has no logical date, so a later successful run never confirms a manual fix (SPEC L10);
- verification is state only, as on Airflow.

It becomes supported only after the contract tests are recorded from the owner's sandbox and a DRY_RUN and a LIVE
hero run pass there (`demo/databricks_job/`).

## Limitations

- **Real Airflow:** exercised only against local, throwaway Airflow 2.10.5 and 3.3.2 in Docker: one automated hero run each, DRY_RUN and LIVE, through a saved connection with `env:` references, healed and verified, 20/20 checks each on 2026-10-27 at commit `88d94ef` (`demo/live_test/results/airflow-2.10.5.json`, `demo/live_test/results/airflow-3.3.2.json`; see [Validating against a real Airflow](#validating-against-a-real-airflow)). Not run against a shared or production Airflow, not under load, not with mapped tasks, and not with the FAB auth manager on 3.x. On Airflow 3 the agent needs operator-issued JWTs (24 h by default) and cannot renew them itself.
- **LLM:** `AnthropicProvider` and `OpenAIProvider` are tested only with stub clients, and MOCK evaluation does not measure diagnostic accuracy.
- **Solution card quality depends on the model** and has been reviewed by a person on **0 cards** so far: the capped live evaluation and its review pack (Phase 8, Y5) have not been run yet. Until then, card prose has been seen only from the scripted MOCK.
- **Spec deviation (OpenAI):** SPEC B3 names Anthropic and the mock as the providers; `OpenAIProvider` was added at the project owner's request. It sits behind the same `LLMProvider` interface, so the trust boundary is unchanged: the model gets only masked, delimited evidence, is offered no tools, and returns text that is parsed into strict schemas; deterministic code still decides confidence, rerun safety, the action and the task list. Evidence text (masked) is sent to whichever provider is configured, and only for a connection whose AI use a HUMAN ADMIN allowed (below).
- **AI use is per connection, off by default (SPEC B3).**
  - **Who sets it.** A HUMAN ADMIN allows or stops AI use for each Airflow connection on Connect a platform (`PUT /airflow-connections/{id}/llm-consent`). Every change is audited as `LLM_CONSENT_CHANGED`. Pipelines without a connection follow `LLM_CONSENT_WITHOUT_CONNECTION`.
  - **When it is checked.** Consent is checked immediately before every request to a real model.
  - **With it off.** Nothing from that connection's incidents is sent: not the investigation, not a re-triage or later cycle, and not the Solution card's prose. Diagnosis runs on the deterministic rules only, so the root cause stays UNKNOWN, and the report says "AI not used: no consent for this connection".
  - **Withdrawing it.** Reports made before a withdrawal are not changed, and what was already sent cannot be recalled from the provider. Rerun safety, confidence, the class, the plan and approval never depend on the model either way.
  - **The MOCK model** sends nothing anywhere, so consent does not apply to it.
- **Verification:** state only. A task reaching success is not proof that its data is correct.
- **Code-fix confirmation:** a manual fix counts as confirmed only when a later run of the same task succeeds after the failure, for the same or a later interval than the failed run. The agent cannot trigger that run: the engineer triggers a test run (or waits for the next scheduled one) and clicks Re-check. A success in a later interval shows the fix works, not that the failed interval's data will. A data-dependent bug can still fail on the rerun, which is why the approver must acknowledge that condition.
- **Write credentials are broader than the agent uses:** Airflow has no clear-only permission (see [Airflow least-privilege roles](#airflow-least-privilege-roles)).
- **Target-write safety:** depends on the opt-in `[triage]` log marker. Pipelines that don't emit it get UNKNOWN, which is BLOCKED. This trusts the pipeline's own log, from the current attempt only. Markers are read from the whole fetched log (not the excerpt shown to the LLM), and when markers disagree the most conservative value wins (e.g. `committed` over an earlier `none_confirmed`).
- **State evidence and rerun safety:** `get_state` evidence is shown in the report but not yet fed into the rerun-safety engine, so a task that declares a concrete state mechanism (watermark, checkpoint, ...) always gets rule R9 (UNKNOWN, blocked) rather than R12 SAFE. This is conservative by design until state reads are wired in.
- **Airflow capabilities:** no lineage, schema, data-quality, state-tracking, code-change or infrastructure-event reads. This caps confidence (the hero's root-cause confidence is MEDIUM).
- **Mapped tasks:** cleared per task id. The executor proceeds only if Airflow's own dry-run listing matches the approved set exactly.
- **Pre-classifier:** recognizes common Postgres, MySQL, SQL Server, SQLite, Spark, AWS/S3, GCP, Airflow and dbt error spellings. Unrecognized text stays `UNRECOGNIZED` and is investigated, never guessed.
- **Metrics:** `GET /metrics` needs a bearer token like every other endpoint; give Prometheus a VIEWER SERVICE principal. Values are computed per scrape from the database.
- **Single process:** one API process (SQLite or PostgreSQL). State changes are serialized in-process, and the database compare-and-set guards against double execution; plan writes are conditional, so even a second process can never overwrite a plan that another one queued or dispatched. The in-process lock is held while a LIVE execution is verified (up to twice `VERIFY_TIMEOUT_SECONDS`); other state-changing calls, including reject, cancel and halt, wait until it finishes. Tables are created at startup; there is no migrations framework yet, so a schema change needs a fresh database or a manual `ALTER`.
- **Incident deduplication:** the index lives in memory and is rebuilt from the database at startup.
- **Notifications:** Slack and email are tested with mocks only.
- **Webhook replay:** the HMAC signature has no timestamp or nonce, so a captured signed request can be replayed; incident deduplication limits the effect to a duplicate notice.
- **Dependencies:** `requirements.txt` uses version ranges, not a lock file, and includes `pytest`, so the Docker image ships it. pip-audit has not been run (it needs network access).

## Roadmap

- Record real Airflow contract fixtures and run the live kit, then a supervised pilot on a non-production Airflow.
- Data-level verification (row counts and DQ hooks), so verification can be `STATE_AND_DATA_CHECKS`.
- Read adapters for state tracking and lineage (e.g. OpenLineage) to lift the confidence ceilings.
- An OIDC `AuthProvider`.
- Postgres with migrations, and multi-process workers with database-level locking.
- Databricks Jobs is built, not yet verified live (paused 2026-12-22). Next step, the read-only test: create the throwaway job `triage_dbx_job` from `demo/databricks_job/`, let it fail once, and set the read token in `DATABRICKS_READ_TOKEN` (with `DATABRICKS_HOST`); then record the contract responses (GET only) and run the agent read-only on that failed run. The write token, the DRY_RUN rehearsal and the live repair come after that, each only with the owner's go.
- More platforms (ADF, Glue, Dagster, Prefect) using the adapter and executor pattern above.
- A live (`--live`) evaluation baseline with real model calls, and calibration of remediation confidence on real outcomes.
