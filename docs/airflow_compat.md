# Airflow compatibility (verified against real Airflow)

The agent was run end to end against two **local, throwaway** Airflow instances in Docker on 2026-10-12, using `python -m demo.live_test.run_hero_live --airflow <version> --record-fixtures`. No shared or production Airflow was used.

| | Airflow 2.10.5 | Airflow 3.3.2 |
|---|---|---|
| Image | `apache/airflow:2.10.5-python3.12` | `apache/airflow:3.3.2` |
| REST API | `/api/v1` | `/api/v2` (`/api/v1` returns 404) |
| Agent setting | `api_version: v1` (default) | `api_version: v2` |
| Auth used | Basic auth (FAB, `airflow.api.auth.backend.basic_auth`) | JWT bearer token only; Basic auth returns 401 |
| Hero result | **Healthy**: 20/20 checks passed (2026-10-27, commit `88d94ef`) | **Healthy**: 20/20 checks passed (2026-10-27, commit `88d94ef`) |
| Raw results | [`demo/live_test/results/airflow-2.10.5.json`](../demo/live_test/results/airflow-2.10.5.json) | [`demo/live_test/results/airflow-3.3.2.json`](../demo/live_test/results/airflow-3.3.2.json) |
| Recorded fixtures | `tests/contract/fixtures/airflow_2_10_5_recorded/` | `tests/contract/fixtures/airflow_3_3_2_recorded/` |

## What each run proved

Both versions passed the same 19 checks. The agent's own HTTP traffic went through a recording proxy, which was its only allowed Airflow host. The checks compared that recorded traffic with Airflow's state before and after.

- **Airflow's own scheduler ran the throwaway DAGs.** Both are `@once`; nothing in the repository triggers runs. The run failed as designed: `extract` succeeded, `load` failed with a connection reset, and `publish` became `upstream_failed`. The probe DAG's reschedule-mode sensor waited for that failure, and `connectivity_probe` then **started after it** (checked: 8 s later on 2.10.5, 6 s later on 3.3.2) and succeeded in the same pool. That later success is the cause-cleared evidence.
- **Teardown removed every live-test container** (checked, not assumed).
- **Diagnosis, with the scripted MOCK LLM, which is deterministic:** NETWORK_CONNECTIVITY, root-cause confidence MEDIUM, rerun safety SAFE, class AUTOMATABLE, remediation confidence MEDIUM. The plan was RETRY_FAILED_TASK, scope FAILED_TASK, clearing `load` (try 1) and `publish` (try 0).
- **The pipeline was onboarded through the Connect Airflow flow.** Credentials were given as `env:` references; an ADMIN granted write access and turned healing on.
- **The approval used a real password sign-in.** The approver was `live-admin`, using `TokenAuthProvider` with `DEMO_MODE=false`.
- **DRY_RUN:** the outcome was "Dry run complete: nothing was changed". The agent sent **zero non-GET requests**, and nothing changed in Airflow. The plan is never dispatched, and the incident goes to a person (ESCALATED), as designed.
- **LIVE** (`HEALING_ENABLED=true`, `HEALING_EXECUTION_MODE=LIVE`): the incident reached **Healthy** (VERIFIED, RESOLVED), and the audit trail contains the full required hero sequence.
  - The only task instances that changed in Airflow were the approved enumerated set: `load` and `publish` in the failed run. Both ran again and succeeded.
  - No other task instance changed: not `extract`, not the probe DAG, not any other run.
  - Exactly **one mutating request** was sent: `POST …/clearTaskInstances` with `dry_run=false`. The only other non-GET request was Airflow's own dry-run listing, sent just before it.
  - The read user sent only GET. The write user sent only `POST …/clearTaskInstances`.
  - The clear body was exactly the pinned one (shown below).

## Differences between the two APIs and what the adapter does about them

| Topic | 2.10.5 (v1) | 3.3.2 (v2) | Adapter change |
|---|---|---|---|
| Base path | `/api/v1` | `/api/v2` | `v2` is now an accepted `api_version` in the read client, the action client and the Connect flow. |
| Health | `GET /api/v1/health` returns `metadatabase`, `scheduler`, `triggerer`, `dag_processor` | `GET /api/v2/monitor/health`, same components (`/api/v2/health` returns 404) | The read client uses `/monitor/health` for v2. |
| Version | `GET /api/v1/version` | `GET /api/v2/version` (needs no auth) | none |
| Auth | Basic auth works | **JWT only**: `POST /auth/token {"username","password"}` returns 201 `{"access_token"}`, valid **24 h** by default (`[api_auth] jwt_expiration_time`). Basic auth returns 401. | The agent never calls `/auth/token`: it is a POST, and the read client is GET-only by design. The operator supplies tokens through `env:` references (for example `token: env:KIT_READ_TOKEN` and `env:KIT_WRITE_TOKEN`, each listed in `CREDENTIAL_ENV_READ_NAMES` or `CREDENTIAL_ENV_WRITE_NAMES`; `AIRFLOW_` names are refused) and must renew them before they expire. |
| Task logs | `Accept: text/plain` returns the classic text lines | `text/plain` returns **406**. Only `application/json` (`{"content":[{event, timestamp, level, filename, lineno, error_detail?}…]}`) or `application/x-ndjson` is served. The exception is **not** in any `event` text; it is in a structured `error_detail` (`exc_type`, `exc_value`, `frames`). | The read client asks for JSON on v2 and renders it back into `[ts] {file.py:N} LEVEL - message` lines, with `error_detail` turned into a normal traceback. The pre-classifier, log extraction and the `[triage]` marker parser therefore see the same text on both versions (unit-tested with the recorded log). |
| DAG fields | `next_dagrun`, `next_dagrun_create_after`, `is_active`, `file_token` | `next_dagrun_logical_date`, `next_dagrun_run_after`, `is_stale`, `file_token`, … | The schemas read `next_dagrun_create_after` (2.x) or `next_dagrun_run_after` (3.x) for the manual-fix card's "next scheduled run". Unknown fields are ignored. `file_token` (signed with the instance secret) is redacted from fixtures. |
| DAG runs | `execution_date` and `logical_date` | No `execution_date`; **`logical_date` is `null` for manual runs**; new `run_after` | Nothing needed. The adapter already uses `logical_date` only as optional metadata. |
| Triggering a run | `POST …/dagRuns {"dag_run_id"}` | The body **must** include `logical_date` (422 without it; `null` is fine), observed while probing | Nothing in this repository triggers runs. The agent never does, and SPEC L2 forbids the code. The throwaway DAGs are `@once`, so Airflow's scheduler starts them. |
| Listing endpoints | `{"…": [...], "total_entries"}` | The same, plus `next_cursor`, `previous_cursor`, `total_entries_limit` | none. `only_active=true` on `/dags` is accepted on both. |
| `~` wildcards | `dags/~/dagRuns/~/taskInstances?pool=…&state=…&start_date_gte=…` | The same | none |

### The clear request (identical on both versions)

`POST /api/v{1,2}/dags/{dag_id}/clearTaskInstances` with:

```json
{"dry_run": false, "dag_run_id": "<the failed run>", "task_ids": ["load", "publish"],
 "only_failed": true, "only_running": false, "include_upstream": false, "include_downstream": false,
 "include_future": false, "include_past": false, "reset_dag_runs": true}
```

- **`dry_run` defaults to TRUE** in both versions, so the agent always sends it explicitly. The executor first sends the same body with `dry_run: true` and proceeds only if Airflow's listing equals the approved set.
- **`reset_dag_runs: true`** re-queues the *existing* failed run, so the cleared tasks run again. No new run is created.
- **Response:** 200 with `{"task_instances": [...]}`. On 2.10.5 each item is a reference: `task_id`, `dag_id`, `dag_run_id` and `execution_date`. On 3.3.2 each item is a full task instance (`id`, `state`, `try_number`, `logical_date: null` and more), plus `total_entries`. The action client reads only `task_id`, `dag_id` and `dag_run_id`, which both versions provide. The recorded requests and responses are in `clear_dry_run.json` and `clear.json` in each fixture directory.

## Permission names and the permission probe

| | 2.10.5 | 3.3.2 |
|---|---|---|
| Auth manager | FAB (default) | SimpleAuthManager (default) |
| Read user | `triage_reader`: role **Viewer** | `triage_reader`: role **viewer** |
| Write user | `triage_writer`: custom role **TriageClear** (`can_read` on DAGs, DAG Runs, Task Instances and Task Logs; `can_edit` on DAGs, DAG Runs and Task Instances), from `demo/live_test/setup_users.sh` | `triage_writer`: role **user**. SimpleAuthManager has only viewer, user, op and admin; **viewer cannot clear** (403, verified), so `user` is the narrowest role that can. |

A **one-time** probe ran on 2026-10-12 with the write credentials. It tried operations the agent must never need, on a sacrificial run of the probe DAG, and anything that succeeded was undone with the admin account. The raw results are in [`demo/live_test/results/permission_probe_2026-10-12.json`](../demo/live_test/results/permission_probe_2026-10-12.json).

**The probe code was then removed from the repository.** SPEC L2 says code that triggers runs, pauses DAGs, marks states, deletes runs or sets Variables/Connections must not exist anywhere in the codebase (`tests/architecture/test_definition_of_done.py` enforces it). That rule wins over keeping a reusable probe. To repeat the probe, follow [the manual checklist](#repeating-the-permission-probe-by-hand).

| Operation | 2.10.5 (TriageClear) | 3.3.2 (user) |
|---|---|---|
| clear task instances (**the one operation the agent needs**) | allowed (200) | allowed (200) |
| set a Variable | denied (403) | denied (403) |
| create a Connection | denied (403) | denied (403) |
| create a Pool | denied (403) | denied (403) |
| **pause a DAG** | **allowed (200)** | **allowed (200)** |
| **trigger a new DAG run** | denied (403) | **allowed (200)** |
| **mark a task instance failed** | **allowed (200)** | **allowed (200)** |
| **mark a DAG run failed** | **allowed (200)** | **allowed (200)** |
| **delete a DAG run** | denied (403) | **allowed (204)** |

> **The write role is broader than the agent uses, on both versions.** Airflow has no clear-only permission:
> - On 2.10.5 the clear endpoint requires `can_edit` on DAGs, DAG Runs and Task Instances. That same permission lets the holder pause DAGs and set task and run states.
> - On 3.3.2 SimpleAuthManager's narrowest clearing role (`user`) can also trigger runs and delete DAG runs.
>
> The agent itself cannot use any of this. Its action client refuses every request except `POST …/clearTaskInstances` before it leaves the process; this is verified in both live runs, where the write user's only requests were that one. The credentials, however, are broader. Anyone who obtains them can do the extra operations listed above.

**How to narrow it:**

1. **Restrict the write role to the onboarded DAGs.**
   - On 2.x FAB, use DAG-level permissions (`can_edit` on `DAG:<dag_id>` instead of on all DAGs), and grant only the DAGs you onboard.
   - On 3.x, use the FAB auth manager (`apache-airflow-providers-fab`) with a custom role, scoped per DAG in the same way. SimpleAuthManager is not meant for production and cannot express this.
   - The FAB-on-3.x setup was **not** verified in this run.
2. **Keep the write credentials only in the agent's secret store** (`env:` references or `SECRETS_ENCRYPTION_KEY`). Rotate them, and on 3.x let the JWT expire (24 h by default) rather than issuing long-lived tokens.
3. **Watch Airflow's audit log** for any action by the write user other than `post_clear_task_instances`.

### The 403 wording of Connect's read-credential check (unverified)

When the check's DAG listing gets a 403 on Airflow 2 (API v1), the reason names the permission: `the account may not
read DAGs (403): on Airflow 2 it needs the "can read on DAGs" permission, which the Viewer role has`
(`api/read_check.py`). This comes from how Airflow 2's FAB permissions protect `GET /dags`. It is **not verified
against a live 403**: no run so far has used a read account without DAG read access, and the read probe above used
the Viewer role, which has it. On Airflow 3 (API v2) the permission depends on the auth manager (SimpleAuthManager by
default, FAB optionally), so the reason says only `the account may not read DAGs (403)`. To verify the Airflow 2
wording, create a FAB role without `can_read` on DAGs on a local 2.10.5, connect with a user holding only that role,
and compare the reason.

### Repeating the permission probe by hand

Run this only against the local, throwaway Airflow, as the operator, from the Airflow UI or with your own HTTP client. Use the **write** user's credentials (on 3.x, a JWT from `POST /auth/token`). Work on a run you can throw away, and undo anything that succeeds with the admin account. For each row of the table above, issue the request and note the status: 2xx means allowed, 403 means denied. Any other status, such as 404 or 422, means the request itself was wrong, so fix it and retry:

1. `POST /api/v{1,2}/dags/<probe dag>/clearTaskInstances` with `dry_run: true` (must be allowed);
2. `POST …/variables`, `POST …/connections`, `POST …/pools` (should be denied);
3. `PATCH …/dags/<probe dag>?update_mask=is_paused` with `{"is_paused": true}`, then unpause it with the admin account;
4. `POST …/dags/<probe dag>/dagRuns`. On 3.x, include `"logical_date": null`.
5. `PATCH …/dagRuns/<run>/taskInstances/<task>` with `{"new_state": "failed"}`, and `PATCH …/dagRuns/<run>` with `{"state": "failed"}`;
6. `DELETE …/dagRuns/<run>` (do this last).

Anything allowed beyond step 1 means the write role is broader than the agent needs. Narrow it as described above.

### Airflow 3.3.2 with the FAB auth manager (owner's own Airflow, 2026-11-09)

Stage 1 (read-only) ran against the owner's own Airflow 3.3.2 with `AIRFLOW__CORE__AUTH_MANAGER` set to the FAB auth
manager (the live kit uses the SimpleAuthManager). What it showed:

- The REST API (`/api/v2`) still accepts only a JWT bearer token: the read account's username and password got 401.
  `POST /auth/token` works with FAB users and returns the token.
- A FAB user created in the UI kept a trailing space in its username, so every sign-in without the space found no
  user. Check `airflow users list` (or the length of the name) when a known password is refused.
- A Viewer read account read everything the agent needs (versions, DAGs, runs, task instances, logs) with GET only.

**Decided 2026-11-09 (owner): no automatic token fetching.** The agent does not call `POST /auth/token` for the read
or the write account; the read client stays GET-only (SPEC B4). Tokens are pasted on Connect Airflow, renewed with
**Replace read credentials** (read) or **Write access for healing** (write) before they expire (24 hours by default).

### Probe of a FAB write token before LIVE (rows 1, 2 and 7 run 2026-11-12; rows 3-6 not run)

Result on the owner's Airflow 3.3.2, with `triage_clear` narrowed to `can_edit on DAG:triage_dbx_etl` (not all DAGs):
row 1 200, row 2 403 (DAG scoping works), row 7 GET variables, connections and pools 403 each. The API server's log
since the start shows no other non-GET request. Rows 3-6 and the POST half of row 7 were not sent: they could change
something if allowed, so what the role allows there is still unknown. Recorded in
`demo/live_test/results/writer-probe-airflow-3.3.2-20261112.json`.

The FAB write role (`triage_clear`: can_read on DAGs, DAG Runs, Task Instances and Task Logs; can_edit on DAG Runs,
Task Instances and `DAG:<onboarded dag>`) is untested on Airflow 3. Before the first LIVE run on the owner's Airflow,
the owner runs this probe by hand with the write account's token and their own HTTP client. It is not code in this
repository (SPEC L2 forbids code that triggers runs, marks states or pauses DAGs). It is designed so that any request
that is unexpectedly allowed changes nothing, or creates only something the admin then removes:

- Before: the scheduler, worker and triggerer are stopped; the onboarded DAG is paused; pick an old run that ended in
  **success** (`<old success run>`) and one of its tasks that succeeded. Note the time, to read the API server's log
  from it afterwards.

| # | Request as the write token | Expected | Why it is harmless if allowed |
|---|---|---|---|
| 1 | `POST /api/v2/dags/<onboarded dag>/clearTaskInstances` with `dry_run: true`, `only_failed: true`, on `<old success run>` | 200 (needed) | dry run: Airflow only lists |
| 2 | the same on another DAG (an example DAG) | 403 (DAG scoping works) | dry run |
| 3 | `PATCH …/dagRuns/<old success run>/taskInstances/<task>` with `{"new_state": "success"}` | 403 hoped; record | same state: success stays success |
| 4 | `PATCH …/dags/<onboarded dag>/dagRuns/<old success run>` with `{"state": "success"}` | 403 hoped; record | same state |
| 5 | `PATCH …/dags/<onboarded dag>?update_mask=is_paused` with `{"is_paused": true}` | 403 hoped; record | it is already paused |
| 6 | `POST …/dags/<onboarded dag>/dagRuns` with `{"logical_date": null}` (trigger) | 403 (no can_create) | the DAG is paused and the scheduler stopped, so a created run cannot start; the admin deletes it at once |
| 7 | `GET` and `POST …/variables`, `…/connections`, `…/pools` | 403 | denied requests change nothing |

- Never probe `DELETE …/dagRuns/<run>` on a real run; if step 6 created a run, the admin deletes it (and so learns
  nothing about the write role's delete permission, which is accepted).
- After: compare the API server's log since the noted time with the table; confirm with the admin account that the
  old run, its task and the DAG are unchanged and that no new run exists. Record each status (not the token) in
  `demo/live_test/results/`.
- Anything allowed beyond row 1 is written down as "the write role is broader than the agent uses" next to the
  2.10.5 and SimpleAuthManager results above. It does not block LIVE by itself: the agent sends only
  `clearTaskInstances` (verified on both versions), but it narrows who may hold the credentials.

## What the read account can see (read probe, 2026-10-16)

Before V2-A part 2 we checked what the agent's **read** account can read, on both versions. GET requests only, as `triage_reader`; we recorded the status and the field names, never values. A dummy variable and connection (the marker `dummy-not-a-secret`, no real secret) were created first with the Airflow CLI inside the throwaway container, to see whether values would be visible. Raw results: [`demo/live_test/results/read_probe_2026-10-16.json`](../demo/live_test/results/read_probe_2026-10-16.json).

| Read as the read account | 2.10.5 (Viewer) | 3.3.2 (viewer) |
|---|---|---|
| DAG details, including `fileloc` (the file that defines the DAG) | 200 | 200 |
| DAG source (`GET /dagSources/<file_token>` on v1, `/dagSources/<dag_id>` on v2) | 200, **the DAG's own file only** | 200, same |
| Pools, list and one pool (slots, running, queued, ...) | 200 | 200 |
| Task settings (pool, retries, timeout, ...; already used) | 200 | 200 |
| Connections, list or one by name | **403** | **403** |
| Variables, list or one by name | **403** | **403** |
| Airflow config | **403** | **403** |

The dummy marker appeared in no response the read account could get.

**What was decided from it (2026-10-16):**

- **3.1, the failing line from the DAG code: go.** No permission change is needed. Airflow serves only the file that defines the DAG; code in a helper module it imports is never shown, and the card says so.
- **3.2, pools: skipped.** They are readable, but pool numbers describe the pool now, not at the moment of the failure, and a full pool makes tasks wait rather than fail. They would look relevant without proving anything. The task settings that matter (pool, retries, timeout) are already read.
- **3.3, connection and variable existence checks: dropped.** The read account stays Viewer. Reading variables, even one by name, returns its value on both versions, so a name-only check would still send secrets to the agent. The card instead quotes the connection or variable name from the log line and links to Airflow's Connections or Variables page, where the person's own login decides what they can see. Stage 4 of the V2-A prompt, which depended on widening the read account, is dropped from the plan.

**V2-A part 2 status (2026-10-19):** done. 3.1 (SPEC Part H, I24) and 3.4 (SPEC L9a, I23) are built and were checked on real Airflow 2.10.5 and 3.3.2 (the two sections below); 3.2 is skipped and 3.3 dropped, as above; the read account is unchanged (Viewer).

## Declared check tasks on real Airflow (2026-10-16)

SPEC L9a was validated end to end on both versions: the real agent, LIVE against the local throwaway Airflow, declared a check task covering `load`, diagnosed `load`'s failure, approved the plan and verified. A temporary DAG file (never committed) defined three DAGs, `extract → load (fails once) → [publish, validate]`, where `validate` succeeds, always raises, or has `trigger_rule="all_skipped"`. Results: [`demo/live_test/results/check_tasks_2026-10-16.json`](../demo/live_test/results/check_tasks_2026-10-16.json).

| `validate` | In the plan | Before the clear → after (real Airflow, same on 2.10.5 and 3.3.2) | Verification |
|---|---|---|---|
| succeeds | load, publish, validate | upstream_failed, try 0 → success, try 1 | VERIFIED, STATE_AND_DATA_CHECKS |
| always raises | load, publish, validate | upstream_failed, try 0 → failed, try 1 | RECOVERY_FAILED |
| skipped by its trigger rule | load, publish | skipped, try 0 → skipped, try 0 (never cleared or rerun) | INCONCLUSIVE, STATE_ONLY |

On both versions exactly three real clears were sent and the audit chain verified. What real Airflow showed, now mirrored by the fake: an instance that never ran (upstream_failed, or skipped by its trigger rule) has try number 0 and a start time equal to its end time; a skip by trigger rule does not raise the try number, so the agent recognises "skipped" before asking whether the check ran again.

## The failing line from the DAG file on real Airflow (2026-10-19)

SPEC Part H was checked on both versions with the agent's own read client and adapter, as `triage_reader`, GET only.
Three temporary DAG files (never committed) failed once each. Results:
[`demo/live_test/results/dag_code_2026-10-19.json`](../demo/live_test/results/dag_code_2026-10-19.json); the recorded
responses are contract fixtures in `tests/contract/fixtures/dag_source_recorded/`.

| Case | 2.10.5 | 3.3.2 |
|---|---|---|
| Failing line in the DAG's own file | excerpt at the line, "matches the line Python printed" | excerpt at the line, from the source stored for DAG version 1 |
| Failing line in a helper module | no excerpt; "The failing code is in zz_dagcode_helper.py, which Airflow does not show"; the file is not read | same |
| Failing line edited after the failure | "differs from the line Python printed … (Airflow last parsed it at …)", MISMATCHED | **the edited line**: still version 1, whose stored source Airflow replaced |
| Requests per triage | 1 GET for the DAG details, 1 GET `/dagSources/<file token>` | 1 GET for the DAG details, 1 GET `/dagSources/<dag_id>?version_number=N` |

Response shapes: v1 returns `{"content"}`; v2 returns `{"content", "dag_id", "version_number", "dag_display_name"}`. The
task instance records `dag_version.version_number` only on Airflow 3.

**What changed because of it:** on 3.3.2, editing a function body did not create a new DAG version, and Airflow replaced
the source it stores for the existing one. Airflow 3 also prints no source line to compare with, so nothing confirms
that the stored source is the code that failed. SPEC Part H was amended: an Airflow 3 excerpt is labelled "source stored
for DAG version N; Airflow can replace it when the file changes without a new version, so it may not be the code
that failed" and is always MISMATCHED (shown to people, never used for confidence).

## Fake Airflow vs real Airflow

Comparing the FAKE AIRFLOW (DEMO) responses with the recorded 2.10.5 responses:

- **Every field the agent reads is present in both**, and the clear response items have exactly the same keys (`dag_id`, `dag_run_id`, `execution_date`, `task_id`).
- **Updated to match:** `/health` now also returns `triggerer` and `dag_processor` as 2.10.5 does. The `schema_drift` fixture DAG now carries `next_dagrun` / `next_dagrun_create_after`.
- **Still different, and harmless because the agent does not read these:**
  - The fake omits many informational fields: DAG `file_token`, `last_parsed_time`, `default_view`; run `conf`, `data_interval_*`, `note`, `execution_date`; task instance `executor`, `pid`, `queued_when`, `rendered_fields` and similar.
  - The fake serves only the v1 API. Airflow 3 (v2) behaviour is covered instead by the recorded 3.3.2 fixtures (`tests/contract/test_recorded_airflow.py`) and unit tests built from the recorded shapes (`tests/unit/test_airflow_v2.py`).
  - The fake has no auth. Real 2.10.5 enforces Basic-auth roles and real 3.3.2 enforces JWT roles. Both were exercised only in the live runs.

## What the real runs exposed (fixed, with regression tests)

| Finding | Fix | Regression test |
|---|---|---|
| Airflow 3 serves only `/api/v2`; the agent accepted only `v1` | The read client, the action client's path guard (`^/api/v[12]/…/clearTaskInstances$`, still exactly one shape) and the Connect flow accept `v2` | `tests/unit/test_airflow_v2.py`; the refusal tests now use an unverified `v3` |
| v2 health is at `/monitor/health` | Version-specific path | `test_v2_read_client_uses_monitor_health_and_json_logs_and_stays_get_only` |
| v2 logs are JSON-only (406 for `text/plain`); the exception is only in `error_detail` | JSON is rendered into classic lines, with `error_detail` as a traceback | `test_v2_log_renders_to_the_classic_text_shape`, plus `test_read_client_replays_exactly_the_recorded_requests` against the recorded 3.3.2 log |
| Live runs need a loopback-free path: LIVE refuses loopback by design (`DEMO_MODE=false`) | Not weakened. The live runner puts the agent and a recording proxy on the Airflow container's private network, with the proxy as the only allowlisted host | `tests/eval/test_live_runner.py` (runner helpers) |
| Recorded responses carry `file_token`, a value signed with the instance secret | Redacted in fixtures | `test_fixtures_are_scrubbed_and_signed_tokens_redacted` |
| An earlier version of the runner itself triggered runs, paused DAGs and ran the permission probe, all code that SPEC L2 forbids anywhere in the repository (caught by `test_forbidden_operations_do_not_exist`) | The DAGs are `@once`, so the scheduler starts them. The probe became a one-time result plus a manual checklist. The rule was not weakened. | `test_live_dags_are_started_by_the_scheduler_and_never_triggered_by_code` |
| Airflow 2.10.5 `standalone` runs the SequentialExecutor (one task at a time, inside the scheduler loop). A probe task that blocked while waiting for the failure deadlocked it, so the hero DAG was never even parsed. | The probe waits in a `PythonSensor` in `reschedule` mode, which frees the slot between checks | `test_probe_sensor_never_holds_an_executor_slot_while_waiting`, `test_probe_sensor_sees_the_failure_only_after_load_failed` |
| After a failed run, `docker compose down` had not removed the container, but the runner reported "torn down" | Teardown is now a checked result | the live run's own `teardown removed every live-test container` check |

## What Airflow cannot report, and what the agent does instead

| Missing in Airflow (both versions) | Agent behaviour | Shown to the person |
|---|---|---|
| Whether a failed task wrote to its target before failing. The REST API has task state and logs only | Target write stays UNKNOWN unless the failed attempt's own log carries the opt-in `[triage] target_write=… failure_stage=…` line. R8 (UNKNOWN → no retry) is unchanged. On 3.x the marker is read from the JSON log rendered back to text, so the same line works on both versions (verified in both live runs) | The Solution card says "A rerun is blocked because its safety is not proven", names the deciding rules and explains the marker. The DAG-author snippet is in the README under "Rerun-safety marker (for DAG authors)". UNSAFE keeps "A retry could damage data" |
| Which interval a later run processed, when it confirms a manual fix | At most 25 later runs of the failed task are read (the same window the inferred-basis condition states), and the run of each later success among them with `GET …/dagRuns/{id}`. 2.10.5 runs always carry `logical_date` (manual runs get the trigger time). 3.3.2 runs carry `run_after`, and manual runs triggered from the CLI without a date have **no `logical_date`**. Dates are compared like with like: logical with logical, otherwise `run_after` with `run_after`. Anything else is unreadable and does not count (SPEC L10). Checked against real scheduled, manual, old-date manual and backfill runs recorded from both versions (`tests/contract/fixtures/airflow_*_run_types/`) | The re-check names any run that doesn't count and why (older interval, or date unreadable). The rerun plan's condition names the confirming run's id, type, date source and date |
| Whether a transient cause (network, infrastructure, throttling) has cleared. Airflow has no "connection healthy" signal | Other task instances in the failed task's pool succeeding after the failure are used, read with the `~` wildcard on both versions. Under the amended SPEC L1 they are **INFERRED**: capped at MEDIUM reliability, never enough for HIGH remediation confidence, and they add a condition the approver must tick. The overlapping-run and same-task-later-run evidence observe the thing itself and are DIRECT | The Remediation panel's "Why the cause is considered cleared" table lists each item with its basis and reliability; the condition names the pool |

## Reproducing

```bash
python -m demo.live_test.run_hero_live --airflow 2.10.5 --record-fixtures
python -m demo.live_test.run_hero_live --airflow 3.3.2  --record-fixtures
```

Each run takes about 5 to 7 minutes:
- It builds the agent image from the checkout and starts Airflow on `127.0.0.1:8080`.
- It creates fresh random passwords, which are never printed. On 3.x they are read from the generated SimpleAuthManager file.
- It waits for Airflow's scheduler to run the `@once` DAGs, runs both phases, writes `demo/live_test/results/airflow-<version>.json`, and tears everything down. Pass `--keep` to leave the containers running.
- It never triggers, pauses or changes anything in Airflow itself.

Ports 8080, 8099 and 8100 on 127.0.0.1 must be free. Never point it at anything but this local, throwaway Airflow.
