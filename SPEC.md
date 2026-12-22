PART A: PRODUCT DEFINITION
A1. Mission and positioning

Build a production-quality MVP: Universal Pipeline Failure Triage & Human-Approved Self-Healing Agent.

V1 is Airflow-only, but the core is platform-independent and adapter-based so other orchestrators can be added later without modifying the core investigation engine.

The system detects failed Airflow executions, collects and validates evidence, investigates, identifies the most likely root cause, determines rerun safety, proposes a remediation, waits for an authenticated engineer to explicitly approve the exact plan, re-checks live state, executes within policy through a controlled executor, verifies the outcome, and either resolves the incident or escalates it.

Positioning statement (use in README):

The V1 agent monitors Airflow pipeline failures, investigates them using evidence from logs, execution history, state and other available sources, determines the root cause and rerun safety, and proposes a remediation. An authenticated engineer must explicitly approve the exact remediation plan before the system can execute it. The agent then performs the approved Airflow recovery, verifies the result, and either resolves the incident or escalates it for further investigation. It does not blindly retry pipelines, and it does not let an LLM directly control production: it investigates first, proves what it can, gets human approval for the exact action, re-checks live state, executes within policy, and verifies the outcome.

Properties: evidence-driven, human-controlled, security-conscious, auditable, deterministic where safety matters, LLM-assisted rather than LLM-controlled.

A2. Core principle and trust boundary

The AI may investigate autonomously. It may not execute remediation without explicit human approval. The LLM can create data describing an action, but it cannot possess the capability to perform the action.

core/ agent/ tools/ security/          ← can read, reason, and produce DATA
        │   NO MUTATION CAPABILITY
        ▼
RemediationPlan (data only)
        ▼
actions/approval/        authenticated human approval, bound to the exact plan hash
        ▼
actions/policy/          deterministic policy validation
        ▼
actions/revalidation/    live-state safety re-check (read-only)
        ▼
actions/executor/        write-ahead, idempotent, single-use dispatch
        ▼
AirflowActionClient      the ONLY mutating client
        ▼
AIRFLOW
A3. What the system is NOT

Not a chatbot, error summarizer, log-reading LLM, unrestricted autonomous agent, blind retry system, code-modification system, database-repair system, Databricks-specific agent, Airflow plugin, or a system that assumes every failure is retryable, assumes watermarks exist, or invents missing evidence. Not a system that "fixes" what is not broken.

A4. V1 scope
Real integration: Apache Airflow only, via REST (httpx). Do not add apache-airflow as a dependency.
Also required (small): a Generic adapter (manual evidence upload; investigation only; healing = NOT_APPLICABLE) and a fake ExamplePlatform adapter inside tests only, to prove platform independence.
Not in V1: ADF, Databricks, Glue, Dagster, Prefect. Leave PipelineAdapter and RemediationExecutor interfaces extensible. Do not build other integrations.
A5. V1 objectives
Detect (poll) or receive (webhook) an Airflow failure.
Normalize it to a universal event.
Discover read capabilities and action capabilities.
Collect evidence with provenance.
Validate freshness.
Mask secrets and PII.
Detect prompt injection in evidence.
Pre-classify deterministically.
Generate competing hypotheses.
Investigate missing evidence (read-only, max 5 calls per cycle).
Determine the most likely root cause.
Compute deterministic confidence and rerun safety.
Validate report grounding.
Classify remediation (AUTOMATABLE, MANUAL_FIX_REQUIRED, NO_ACTION_REQUIRED, BLOCKED) and compute deterministic remediation confidence.
Select the action deterministically and generate a remediation plan.
Wait for explicit, authenticated engineer approval of the exact plan.
Validate policy.
Re-validate live state immediately before execution.
Execute through the controlled Airflow action executor.
Verify the outcome.
Close the incident, re-investigate (bounded), or escalate.
Record a complete, tamper-evident audit trail.
A6. End-to-end flow
AIRFLOW failure
 → AirflowAdapter → PipelineFailureEvent → Capability Discovery
 → Evidence Collection → Normalization → Freshness Check
 → Secret/PII Masking → Prompt-Injection Detection
 → Deterministic Pre-Classifier
 → LLM Investigation Loop (read-only tools, ≤5 calls per cycle)
 → Root Cause → Deterministic Rerun Safety → Deterministic Confidence
 → Grounding Validator
 → Remediation Classification → Remediation Confidence → Deterministic Action Selection
 → Remediation Plan (LLM writes rationale only)
 → HUMAN APPROVAL ── reject / expire / cancel → STOP (never executed)
 → Policy Validation → Live-State Re-validation ── any doubt → BLOCKED
 → Executor (write-ahead, idempotent) → AIRFLOW → Verification
 → VERIFIED → RESOLVED
 → RECOVERY_FAILED → Re-investigate (≤ MAX_HEALING_CYCLES) → ... → ESCALATED
 → INCONCLUSIVE / UNCERTAIN → reconcile or ESCALATED
A7. Hard rules

Rule 1: Investigation is read-only. No investigation tool may modify data, schema, code, Git, infrastructure, configuration, checkpoints, watermarks, offsets, or trigger/rerun/clear/restart anything.

Rule 2: Healing is a separate execution boundary. Remediation actions are never tools available to the LLM. The LLM produces data; only the executor, after approval, policy, and re-validation, performs mutations. The LLM never calls a mutation API, directly or indirectly.

Rule 3: Approval must be explicit, authenticated, and human. Valid: an APPROVED decision from an authenticated HUMAN principal with the required role, for the exact plan, within its validity window. Invalid, and must never lead to execution: no response, timeout, expiry, implied approval, auto-approval, confidence-based approval, SAFE rerun safety, the LLM selecting the action, approval text arriving through a webhook or found in evidence, an identity supplied in a request body, or approval by a service principal.

Rule 4: No fabricated evidence. Use UNAVAILABLE, INSUFFICIENT_EVIDENCE, or NOT_APPLICABLE. LLM output, hypotheses, and recommendations are never evidence.

Rule 5: No watermark assumption. State is an abstract mechanism (watermark, checkpoint, batch ID, Kafka offset, Delta version, cursor, transaction ID, control table, partition state, job state, none, unknown). If the mechanism is unknown and safety cannot be proven, rerun_safety = UNKNOWN.

Rule 6: Healing is off by default. HEALING_ENABLED=false, per-pipeline healing_enabled=false, HEALING_EXECUTION_MODE=DRY_RUN are the defaults. Real execution requires all three to be deliberately changed.

Rule 7: Fail closed. Any error, ambiguity, missing precondition, or unreadable state in the healing path results in BLOCKED, never in execution. Examples that must each be a test: Airflow unavailable → BLOCKED; approval lookup or verification fails → BLOCKED; plan-hash mismatch → BLOCKED; current task state unreadable → BLOCKED; concurrency unknown at execution time → BLOCKED; auth provider unavailable → BLOCKED.

Rule 8: The LLM selects nothing executable. Action type, recovery scope, target, and the enumerated task instances are computed by deterministic code. The LLM may write the rationale and expected-effect text, and may only lower a plan to manual; it can never make a plan executable or broaden it.

A8. Deployment model and responsibilities (decided 2026-10-21)

One deployment serves one customer. Deployments share no database, encryption key, secrets, notification channels or principals. Isolation between customers comes only from separate deployments. A hosted product that serves several customers from one deployment is out of scope for V1 and would need a different design (ownership on every record, scoped authorization, per-customer keys and channels); nothing in V1 should be read as providing it.

Within one deployment, users are separated only by role (VIEWER, ENGINEER, APPROVER, ADMIN), not by ownership: every principal can see every connection, pipeline and incident of that deployment, and any ENGINEER can use any of its connections. Connections, pipelines and incidents have no owner. The README says this in the same words.

Ownership. Everything a deployment stores (connections and their credentials, pipelines, incidents, evidence, plans, approvals, audit and principals) belongs to the one customer the deployment serves, named by DEPLOYMENT_CUSTOMER_ID.
- The database records that id when it is created (B6), and the audit chain records it in its first event (DEPLOYMENT_BOUND), so the chain itself names the customer. A database upgraded with the README's ALTER statements already has a chain: DEPLOYMENT_BOUND is appended, hash-chained, at its first start after the upgrade, and earlier events are never rewritten.
- Outside DEMO_MODE the server refuses to start without DEPLOYMENT_CUSTOMER_ID, or when it differs from the id recorded in the database.
- This check prevents mistakes, such as pointing one customer's deployment at another customer's database. It does not prevent attacks: someone with server access can change the database or the environment.
- The id is used for nothing else: it is not part of any authorization decision beyond this startup check.
- A principal of one deployment, ADMIN included, has no access to another deployment's connections, because no API, setting or reference reaches another deployment.
- Pipelines are bound to the connection they were imported from: importing a DAG id already registered from another connection is refused (HTTP 409), and the existing registration is unchanged.

Who does what:
- **Operator** (runs the server): hosting, TLS, environment variables (including HEALING_ENABLED, HEALING_EXECUTION_MODE and DEMO_MODE), backups, upgrades, and creating principals with the CLI at the customer's request. The operator approves nothing: it is never listed in any approver_ids and holds no APPROVER role in a customer deployment.
- **Customer's Airflow admin**: creates the read account (read-only role) and the write account (the narrowest role that can clear task instances), restricts the write account to the onboarded DAGs where Airflow allows it, rotates both, and watches Airflow's own audit log for any action by the write account other than clearing task instances.
- **Customer engineer** (ENGINEER): connects Airflow with the read account, imports pipelines and answers the onboarding questions, diagnoses, attests manual fixes, and may ask for healing to be set up (Part Q).
- **Customer admin** (HUMAN ADMIN): saves the write account, turns healing on per pipeline, sets allowed actions and approver_ids. The ADMIN role does not allow approving (L5).
- **Customer approvers** (HUMAN APPROVER listed in the pipeline's approver_ids): the only people who may approve a plan for that pipeline. Each executed clear is the responsibility of the approver(s) whose approval it consumed; the agent's audit log names them, and Airflow's own log names the write account.

Server access cannot be technically excluded: someone who controls the server can create principals or change data. Every principal change, from the API or the CLI, is therefore audited (I25), so a principal the customer did not ask for is visible to the customer's admin, not prevented. In particular, an operator of a self-hosted deployment with CLI access can give themselves the APPROVER role and add themselves to approver_ids: that is audited and visible to the customer's admin, but not prevented. The README says so in the same words.

PART B: ARCHITECTURE
B1. Project structure
pipeline_failure_triage/
├── core/
│   ├── models/            # all Pydantic models and enums (incl. ActionType)
│   ├── evidence/          # normalization, freshness, provenance, log extraction
│   ├── taxonomy/
│   ├── reasoning/         # hypothesis engine, confidence, remediation_confidence, grounding
│   ├── safety/            # rerun safety engine
│   ├── remediation/       # plan model, plan hashing, classification, deterministic action
│   │                      # selector, incident state machine, audit chain. DATA/LOGIC ONLY.
│   └── registry/          # adapter registry
├── adapters/
│   ├── base/              # PipelineAdapter, RemediationExecutor interfaces
│   ├── airflow/           # AirflowReadClient + AirflowAdapter (GET only)
│   └── generic/
├── tools/                 # READ-ONLY investigation tools + registry
├── security/{sql_policy,pii,secrets,prompt_injection,auth}.py
├── agent/{triage_agent,investigation,remediation,prompts,llm_provider}.py
├── actions/               # ══ APPROVAL-GATED HEALING BOUNDARY ══
│   ├── registry.py        # ActionRegistry / ActionSpec
│   ├── approval/          # approval service
│   ├── policy/            # policy engine
│   ├── revalidation/      # live-state re-check
│   ├── executor/          # executor + reconciliation
│   ├── verification/
│   └── airflow_actions.py # AirflowActionClient + Airflow RemediationExecutor
├── api/{routes,webhooks,orchestrator}.py
├── database/{models,repository}.py
├── notifications/
├── frontend/streamlit_app.py
├── evaluation/{scenarios,evaluator}.py
├── demo/{fake_airflow,live_test,scenarios}/
├── tests/{unit,integration,security,architecture,remediation,eval}/
├── requirements.txt  .env.example  Dockerfile  docker-compose.yml  README.md  SPEC.md
B2. Platform independence and import boundaries (enforced by AST/import-linter tests)
core/, agent/, tools/, security/ must not import any platform SDK, any adapters/<platform>/ module, or anything under actions/.
actions/ must not import platform SDKs. Only actions/airflow_actions.py may speak Airflow HTTP (via httpx, no Airflow package).
agent/ and tools/ can never import actions/. core/remediation/ contains no executor, no HTTP client, and no capability to mutate anything.
AirflowActionClient may be constructed only inside actions/. Only api/ (approval handler / orchestrator) may call actions.executor.
No if platform == "airflow" in core.
B3. Stack

Python 3.11+, FastAPI, Streamlit, Pydantic v2, SQLAlchemy + SQLite, httpx, pytest, python-dotenv, structured logging.

LLM: LLMProvider → AnthropicProvider, OpenAIProvider, MockLLMProvider. Model from ANTHROPIC_MODEL (Anthropic) or OPENAI_MODEL (OpenAI). No API key → llm_mode = MOCK; mock output is scripted and clearly labeled. Never hard-code keys.

Provider selection (LLM_PROVIDER, deterministic, decided at startup in core/config.py):
- auto (default): Anthropic if ANTHROPIC_API_KEY is set, else OpenAI if OPENAI_API_KEY is set, else MOCK.
- anthropic / openai: force that provider. Startup fails if its API key is missing.
- Whenever the OpenAI provider is used, OPENAI_MODEL is required (there is no default model name); startup fails without it.
- OpenAIProvider was added at the project owner's request (V1 deviation from "Anthropic only"). It sits behind the same LLMProvider interface, so the trust boundary is unchanged: it receives only masked, delimited evidence, is offered no tools, and its text is parsed into strict schemas; deterministic code still decides confidence, rerun safety, the action and the task list. Evidence text (masked) is sent to whichever provider is configured.
- Tests and the MOCK evaluator never use a real provider: the test suite blanks both keys, and the evaluator uses a real model only with --live.

Per-connection LLM consent (default off).
- Each Airflow connection has llm_consent, off by default, set only by a HUMAN ADMIN on Connect Airflow and audited (LLM_CONSENT_CHANGED: who, connection, on or off).
- Consent is read immediately before every LLM request, never only at diagnosis. With it off, nothing from that connection's incidents is sent to any LLM provider: investigation, re-investigation and the solution prose run on the deterministic path only, and the report says "AI not used: no consent for this connection". Rerun safety, confidence, class, selection and approval are deterministic either way (unchanged).
- Incidents diagnosed before consent was withdrawn keep their reports as they are, with text already written by the model still labelled as such. From the withdrawal on, no further request about them goes to a provider: a later cycle, a fix-applied re-collection or a re-triage runs on the deterministic path and says why. Their plans, approvals and plan hashes are unchanged (the model's text is not part of the hash). What was sent before the withdrawal cannot be recalled from the provider; the Connect page says so when consent is turned off.
- Turning consent on applies from the next LLM request; it never re-runs past diagnoses.
- The DAG-file excerpt (Part H) is sent only when SEND_CODE_EXCERPT_TO_LLM=true and the connection's consent is on.
- Pipelines without a connection follow LLM_CONSENT_WITHOUT_CONNECTION (default false).
- Named tests: test_consent_off_sends_nothing_to_provider (investigation and solution prose, request-recording provider); test_consent_withdrawn_mid_incident_stops_later_cycles; test_reports_before_withdrawal_unchanged; test_consent_change_admin_only_and_audited; test_excerpt_needs_both_switches; test_no_connection_follows_llm_consent_without_connection.

B4. Credential separation
Read credentials → AirflowReadClient: GET only. A test asserts it has no code path issuing non-GET requests.
Write credentials → AirflowActionClient: used only by the executor (its pre-flight dry-run and the approved clear) and by the write-access check below. Under HEALING_EXECUTION_MODE=LIVE, write credentials come only from the plan's own Airflow connection (B5, "Write credentials in LIVE"), never from server environment variables.
README documents least-privilege Airflow roles: read-only for the read client; for the action client, only the permission to clear task instances.

Write access must be a different Airflow account from read access: saving write credentials whose token or username (case ignored) matches the read credentials is refused, and so is an env: reference not set on the server.

Write-access check (LIVE only). When an ADMIN saves write credentials, or presses Test write access, and HEALING_EXECUTION_MODE=LIVE, the API sends Airflow, as the write user, one clearTaskInstances request with dry_run=true (sent explicitly in the body, fixed in code, never a parameter), only_failed=true, every include_* off and reset_dag_runs=false, for the latest DAG run of a pipeline on that connection. Airflow only lists what it would clear; nothing changes. The check never sends any other request as the write user. It is limited to WRITE_CHECKS_PER_HOUR per connection (default 6; more are refused with 429), and every attempt, refused or not, is audited (WRITE_ACCESS_CHECKED) with who, the connection, the credential version and the result, never a credential.
- 401 or 403: the save is refused with the reason (the credentials are wrong, or the user may not clear).
- No DAG run to preview, or Airflow unreachable: the credentials are saved marked "not verified", with the reason. The executor's own dry-run listing still guards every real clear.
- Success: the connection's write access is "verified", bound to four things recorded with it: the credential version, the credential fingerprint (below), that the server was in LIVE, and the time. It counts as verified only while all four still hold and the time is less than WRITE_CHECK_MAX_AGE_HOURS ago (default 24); otherwise it is "not verified", with the reason.

Read-credential check (Connect Airflow, read replacement, Test). Connect Airflow, replacing read credentials, and Test check the read credentials with GET requests only, through the read client and the URL-safety rules, redirects never followed: Airflow's version, its health, and one DAG listed (Airflow 2 answers /version and /health without authentication, so only the listing proves the account).
- Each request has CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS and the whole check CONNECT_CHECK_DEADLINE_SECONDS.
- 401 or 403 refuses the save; nothing is stored or changed. Unreachable, slow, redirecting or odd answers save with the reason; an account that sees no DAGs saves with a warning. Every reason is one of a fixed set of texts; no response body, header or credential is ever part of a reason, a log line or an audit payload.
- Every attempt is audited (CONNECTION_CHECKED) and limited (per principal, per connection for Test, per target host and port, per server), as in B5.
- Airflow 2 or 3 is detected first: GET /api/v2/version, then /api/v1/version. A 200 whose version has the matching major version, or a 401/403, identifies the API. When neither does, Connect is refused with reason version_unknown and the person then chooses Airflow 2 or 3. A version sent by a client is used when detection fails, accepted when it agrees, and refused (version_mismatch) when detection finds the other version.

Credential fingerprint. When write credentials are verified and when a plan is approved, the server records a keyed fingerprint of the resolved credential values: HMAC-SHA256 under a key derived from SECRETS_ENCRYPTION_KEY, over the resolved username, password and token. This covers env: references, whose value can change on the server without any change in the agent. The fingerprint is compared again when the credentials are used (L6, L7, and immediately before dispatch, L8); a different value gives BLOCKED with "credential value changed", and nothing is sent. The fingerprint is never shown, logged or returned, and it cannot be used to recover a credential.
The request is built only by code in actions/ and is recorded in the audit log without credentials. In DRY_RUN nothing but GET is ever sent to Airflow (I9 unchanged); write access saved there is marked "not verified in DRY_RUN".

Credential references. A credential field may hold an env:NAME reference instead of a typed value. References are for single-tenant or self-hosted deployments, where the customer controls the server's environment. In a deployment the operator hosts for a customer, both lists below stay empty and the customer types credentials, which are stored encrypted.

References are split by purpose:
- a read credential may name only a variable listed in CREDENTIAL_ENV_READ_NAMES;
- a write credential may name only a variable listed in CREDENTIAL_ENV_WRITE_NAMES.
Each list is comma-separated. An entry is an exact name, or a prefix of at least 4 characters followed by _* (for example KIT_READ_*). A bare *, and any other wildcard form, is refused. Both lists are empty by default, so references are refused until the operator lists them.

Whatever the lists say, these names are always refused: every variable in B5; every name beginning with AIRFLOW_, NOTIFY_, LLM_, ANTHROPIC_, OPENAI_, SECRETS_, WEBHOOK_, DATABASE_, AUTH_ or CREDENTIAL_; and, outside DEMO_MODE, every name beginning with DEMO_.

At startup the server refuses an entry that names or could match a refused name, a malformed entry, and a name that matches both lists. It then prints, for each list, the names of the variables currently set that the list matches (names only, never values).

A reference is checked when it is saved, and again when it is resolved, which happens immediately before each use by a client. A reference that is no longer allowed, or names a variable that is not set, fails closed with the variable name as the reason (never its value), and nothing is sent to Airflow.

Rotation and revocation:
- A HUMAN ADMIN may replace a connection's write credentials (PUT /airflow-connections/{id}/write-credentials) or remove them (DELETE /airflow-connections/{id}/write-credentials).
- An ENGINEER or ADMIN may replace its read credentials (PUT /airflow-connections/{id}/read-credentials); the read account must still differ from the write account.
- Neither can change the connection's base URL or API version: a different Airflow is a new connection.
- Each replacement or removal gives the connection a new server-generated credential version. It is audited (AIRFLOW_CREDENTIALS_REPLACED, AIRFLOW_CREDENTIALS_REMOVED) with who, the connection, which credential (read or write), and the old and new version, never a credential, fingerprint or reference value.
- It BLOCKS every unexecuted plan (NOT_EXECUTED, pending or approved) of that connection's pipelines, audited with reason "Airflow credentials changed", so the run is diagnosed again (Part N). Plans already QUEUED, RUNNING or UNCERTAIN are not touched: the executor and reconciliation finish them as in L8.
- Nothing ever falls back to another connection, the env-configured Airflow or FAKE AIRFLOW.

Attribution in Airflow. Airflow's own logs show every clear as performed by the customer's write account, not by the person who approved it. Customers should use a dedicated write account for the agent and no one else. Who approved each clear is recorded only in the agent's audit log (APPROVAL_GRANTED and EXECUTION_DISPATCHED), which names the approver(s), the plan hash, the connection and the credential version.
B5. Environment variables (put all in .env.example with safe defaults)
DEMO_MODE=true
AUTH_PROVIDER=demo                  # demo | token
HEALING_ENABLED=false
HEALING_EXECUTION_MODE=DRY_RUN      # DRY_RUN | LIVE
MAX_HEALING_CYCLES=2
APPROVAL_TTL_MINUTES=60
HIGH_RISK_APPROVALS=2
MAX_TASKS_CLEARED=25
MAX_ACTIONS_PER_DAG_PER_HOUR=2
VERIFY_POLL_SECONDS=10
VERIFY_TIMEOUT_SECONDS=600
RECONCILE_ATTEMPTS=3
RECONCILE_INTERVAL_SECONDS=5
AIRFLOW_API_BASE_URL=
AIRFLOW_API_VERSION=                # set per target Airflow version
AIRFLOW_READ_USERNAME= / AIRFLOW_READ_PASSWORD= (or token)    # env-configured Airflow: investigation (GET) only
AIRFLOW_WRITE_USERNAME= / AIRFLOW_WRITE_PASSWORD= (or token)  # DEMO_MODE / DRY_RUN only; refused with LIVE (below)
LLM_PROVIDER=auto                   # auto | anthropic | openai
ANTHROPIC_API_KEY=
ANTHROPIC_MODEL=
OPENAI_API_KEY=
OPENAI_MODEL=                       # required whenever the OpenAI provider is used
WEBHOOK_SECRET=
DATABASE_URL=sqlite:///./triage.db
MAX_LOG_BYTES= / MAX_EVIDENCE_BYTES= / MAX_LLM_INPUT_TOKENS=
IDEMPOTENCY_DECLARATION_DAYS=90       # an owner idempotency declaration expires this long after it was made or re-confirmed (F1)
CHECK_DECLARATION_DAYS=90             # a declared check task expires this long after it was made or re-confirmed (L9a)
SEND_CODE_EXCERPT_TO_LLM=false        # send the scrubbed DAG-file excerpt (Part H) to the LLM; people always see it
CREDENTIAL_ENV_READ_NAMES=            # env: references allowed for read credentials (B4); empty = none; keep empty when hosted
CREDENTIAL_ENV_WRITE_NAMES=           # env: references allowed for write credentials (B4); empty = none; keep empty when hosted
WRITE_CHECKS_PER_HOUR=6               # write-access checks per connection per hour (B4)
WRITE_CHECK_MAX_AGE_HOURS=24          # a verified write-access check counts this long (B4)
DEPLOYMENT_CUSTOMER_ID=               # required outside DEMO_MODE: the one customer this deployment serves (A8)
HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR=3   # across all principals (Part Q); one per principal per pipeline per hour too
CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS=5          # read-credential check (Connect, read replacement, Test): each GET
CONNECT_CHECK_DEADLINE_SECONDS=12                # ... and the whole check
CONNECT_CHECKS_PER_PRINCIPAL_PER_10_MINUTES=10   # read-credential checks per principal per 10 minutes (all three)
CONNECTION_TESTS_PER_CONNECTION_PER_HOUR=6       # Tests of one connection per hour, across all principals
CONNECT_CHECKS_PER_HOST_PER_HOUR=20              # read-credential checks against one Airflow host and port per hour, across all principals
CONNECT_CHECKS_PER_HOUR=60                       # read-credential checks per hour on the whole server
NOTIFY_SLACK_WEBHOOK_URL=
TRUSTED_PROXIES=                      # reverse proxies whose X-Forwarded-For is read (Part M); empty = header ignored
TRUSTED_UI_SERVERS=                   # the agent's own UI servers; exactly one forwarded address each (Part M)
FAILED_SIGN_INS_PER_MINUTE=300        # failed sign-ins per minute, all clients together (Part M); 429 beyond
LLM_CONSENT_WITHOUT_CONNECTION=false  # may incidents of pipelines without a connection be sent to an LLM (B3)
RETENTION_DAYS=180                    # closed incidents' evidence, excerpts and report text kept this long (Part X); 0 = never purge

Startup validation (fail fast):
- AUTH_PROVIDER=demo is refused when HEALING_EXECUTION_MODE=LIVE (see L5).
- LIVE requires HEALING_ENABLED=true, DEMO_MODE=false, AUTH_PROVIDER=token and a valid SECRETS_ENCRYPTION_KEY (it encrypts typed credentials and keys the credential fingerprint, B4).
- LIVE is refused when any AIRFLOW_WRITE_* variable is set: write credentials owned by the operator are not used in LIVE, so their presence must not suggest otherwise.
- The credential-reference lists are validated as in B4.
- TRUSTED_PROXIES and TRUSTED_UI_SERVERS are validated as in Part M, and an entry overlapping the other list is refused.
- Outside DEMO_MODE, DEPLOYMENT_CUSTOMER_ID is required and must match the database (A8).
- The database schema version must match the code (B6).

Write credentials in LIVE. Healing in LIVE runs only for a pipeline imported through Connect Airflow, with the write credentials a HUMAN ADMIN of the customer saved for that pipeline's connection (A8). They are typed and stored encrypted, or are an allowed env: reference (B4). A plan may be approved, and passes policy (L6), live re-validation (L7) and the pre-dispatch check (L8), only when all of these hold:
- the pipeline belongs to the same connection at diagnosis and now (I22);
- the connection has write credentials, and its current credential version is the one recorded in the approval;
- the write-access check is verified for that version, fingerprint and LIVE mode, within WRITE_CHECK_MAX_AGE_HOURS (B4);
- the credentials resolve now (an allowed, set env: reference, or decryptable ciphertext), and their fingerprint equals the one recorded in the approval.
Anything else gives BLOCKED with the reason, and nothing is sent. The reasons include "no write access saved for this connection", "write access not verified for the current credentials: use Test write access", "Airflow credentials changed", "credential value changed", a reference no longer allowed or not set, a decryption failure, and an unreachable Airflow.

Write rejected at execution. Immediately before the clear, the executor's pre-flight dry-run runs as the write user (L8). A 401 or 403 there (expired, wrong or under-privileged credentials) gives BLOCKED with "write credentials rejected by Airflow (<status>)", clears nothing, is recorded, and returns the connection's write access to "not verified".

Other Airflows in LIVE. A pipeline registered without a connection (the env-configured Airflow) has no executor in LIVE: healing is NOT_APPLICABLE, and it can still be investigated with AIRFLOW_READ_*. FAKE AIRFLOW (DEMO) exists only in DEMO_MODE. Outside DEMO_MODE, a stored connection whose base URL is the demo address is an ordinary URL under the URL-safety rules, and is never mapped to the in-process fake.

What never contains credentials. Credentials, resolved reference values, fingerprints and ciphertext never appear in logs, API responses (including errors), audit payloads, notifications, evidence, reports, Solution cards or LLM prompts. Only the reference name, the credential kind (basic, token or env reference) and the credential version may be shown.

B6. Database schema version

The database records its schema version in a schema_version table, together with DEPLOYMENT_CUSTOMER_ID (A8). A new database is created at the current version. At startup the server refuses to run when the recorded version is older than the code's (a database without the table counts as version 0). It also refuses a version newer than the code's (a downgrade).

The refusal message names the database (without credentials), both versions, and exactly what to do. Either recreate the database (start with an empty one; the old one is kept and nothing in it is migrated), or run the ALTER statements for each step, which are listed in the README section it names, and then start again. For a newer version, it says to run the matching newer code instead.

The server never alters, migrates, empties or deletes an existing database or file by itself, at startup or on refusal.

PART C: UNIVERSAL DATA MODELS (Pydantic v2, fully typed)
C1. PipelineFailureEvent

event_id, platform, orchestrator?, compute_engine?, pipeline_id, pipeline_name?, task_id?, task_name?, execution_id, platform_run_id?, attempt_number?, status, failure_time?, start_time?, end_time?, error_message?, stack_trace?, log_reference?, environment?, source_system?, target_system?, metadata

execution_id is the universal execution identifier; platform_run_id is the original Airflow identifier (dag_run_id). No other platform-specific execution-ID fields in universal models; Airflow-specific IDs (try_number, map_index) go in metadata.

C2. EvidenceItem

evidence_id, category, source, platform, timestamp?, execution_id, attempt_number?, description, value, raw_signal?, normalized_signal?, reliability, sensitivity, temporal_label, provenance, metadata, content_kind

content_kind: TEXT (default: logs, traces, states and every other item) | DAG_CODE_EXCERPT (Part H, failing line from the DAG file). A typed field, never a text convention.

Categories: LOG, ERROR, STACK_TRACE, RUN_HISTORY, SCHEMA, DATA_QUALITY, ROW_COUNT, STATE, TRANSACTION, CODE_CHANGE, LINEAGE, UPSTREAM, DOWNSTREAM, INFRASTRUCTURE, CONFIGURATION, PERMISSION, NETWORK, RESOURCE, OTHER.
reliability: HIGH | MEDIUM | LOW | UNKNOWN. Defaults: current platform error log HIGH; current state/transaction read HIGH; recent relevant commit MEDIUM/HIGH; old monitoring record LOW/MEDIUM; user-provided description or attestation MEDIUM.
temporal_label: CURRENT | HISTORICAL | STALE | MISMATCHED.
provenance: {adapter, capability, tool, source, collected_at, investigation_cycle}.
C3. Evidence provenance

Every item answers "where did this come from?": Adapter → Capability → Tool → Source → EvidenceItem. Only collected signals are evidence. FACT and INFERENCE claims may cite only EvidenceItems.

C4. StateEvidence

mechanism, status, before_value?, after_value?, source, timestamp?, execution_id, reliability, metadata

Mechanisms: watermark, checkpoint, batch_id, kafka_offset, delta_version, cursor, transaction_id, control_table, partition_state, job_state, none, unknown. Statuses (always distinct): NOT_APPLICABLE, UNAVAILABLE, UNKNOWN, AVAILABLE_BUT_UNCHANGED, AVAILABLE_AND_CHANGED. Never convert UNAVAILABLE or UNKNOWN into unchanged.

C5. TaskExecutionPolicy

task_type, write_mode, idempotent: bool|None, state_mechanism, retry_behavior, duplicate_risk, partial_write_risk, concurrency_behavior. Task types: incremental_merge, append, overwrite, full_refresh, upsert, streaming, validation_only, snapshot. Supplied at pipeline registration; idempotent=None = unknown.

C6. Capabilities

Read: run_logs, run_history, schema, row_counts, data_quality, lineage, state_tracking, transaction_history, code_changes, infrastructure_events, configuration, permissions, upstream_status, downstream_status.

Action (ActionCapabilities, declared by the executor): retry_failed_task, retry_failed_dag_run. Generic/unsupported platforms declare none → healing NOT_APPLICABLE.

C7. Hypothesis

hypothesis_id, category, subcategory, statement, status (OPEN|CONFIRMED|REJECTED|INCONCLUSIVE), supporting_evidence_ids, contradicting_evidence_ids, missing_evidence, rank

C8. Claim

claim_id, text, kind (FACT|INFERENCE|RECOMMENDATION), evidence_ids, evidence_categories. FACT and INFERENCE require ≥1 evidence ID.

C9. RemediationPlan (first-class)
remediation_id, incident_id, investigation_cycle, plan_version
plan_hash                     # ALWAYS computed server-side from the persisted plan; never accepted from a client
remediation_class             # AUTOMATABLE | MANUAL_FIX_REQUIRED | NO_ACTION_REQUIRED | BLOCKED
action_type                   # RETRY_FAILED_TASK | RETRY_FAILED_DAG_RUN (null unless AUTOMATABLE)
recovery_scope                # FAILED_TASK | FAILED_DAG_RUN (V1 allows only these)
target                        # {dag_id, dag_run_id, task_id? (FAILED_TASK only)}
task_instances_to_clear       # explicit enumerated list: [{task_id, map_index?, try_number, observed_state}]
parameters                    # derived by code; only_failed is fixed true
reason: Claim                 # grounded; LLM-written text, deterministic facts
supporting_evidence_ids
cause_cleared_evidence_ids    # required for AUTOMATABLE (see L1)
remediation_confidence        # HIGH | MEDIUM | LOW (deterministic)
remediation_confidence_basis
rerun_safety, rerun_safety_rule_trace
preconditions                 # machine-checkable
conditions                    # from SAFE_WITH_CONDITIONS, from an INFERRED cause-cleared basis, and from a fix
                              # confirmed by a later run (L1, L10); each must be acknowledged by the approver
risk_level                    # LOW | MEDIUM | HIGH (deterministic, L2)
expected_effect, rollback_description
requires_approval             # ALWAYS true; a validator rejects false
approval_status               # PENDING | APPROVED | REJECTED | EXPIRED | CANCELLED
approved_by?, approved_at?, rejected_by?, rejected_at?, rejection_reason?, expires_at
action_execution_id?, idempotency_key?
execution_status              # NOT_EXECUTED | QUEUED | RUNNING | UNCERTAIN | SUCCESS | FAILED | BLOCKED
execution_mode                # DRY_RUN | LIVE
execution_started_at?, execution_completed_at?, execution_result?, block_reason?
verification_status           # NOT_VERIFIED | VERIFIED | RECOVERY_FAILED | INCONCLUSIVE
verification_depth            # STATE_ONLY | STATE_AND_DATA_CHECKS
verification_result?
executed                      # derived: true only if a LIVE dispatch was confirmed

plan_hash = SHA-256 over canonical JSON of: incident_id, investigation_cycle, action_type, recovery_scope, target, task_instances_to_clear, parameters, preconditions, conditions, risk_level, supporting_evidence_ids, cause_cleared_evidence_ids, rerun_safety, remediation_confidence, execution_mode. Any change creates a new plan_version, a new hash, and voids prior approvals.

Hash trust rule: the executor must recompute the canonical plan hash from the persisted plan immediately before execution and compare it with the hash recorded in the approval record. A hash supplied by a client is never trusted; it may be used only to detect that the engineer's view was stale (HTTP 409).

Non-AUTOMATABLE plans carry no action_type and can never be executed.

C10. ApprovalRecord

approval_id, remediation_id, plan_version, plan_hash (server-computed), decision (APPROVED|REJECTED), decided_by (principal_id from the auth layer), principal_type (HUMAN), role, decided_at, conditions_acknowledged, comment?, expires_at, consumed (bool), connection_id?, credential_version?, credential_fingerprint? (B5; recorded by the server for a plan on a connection, never accepted from a request body, never shown).

Approval is valid only for the exact plan_hash, exact incident, exact target and scope, and within its validity window:

if now >= expires_at: approval = EXPIRED; execution = BLOCKED

Single-use: consumed by exactly one execution.

C11. AuditEvent (append-only, hash-chained)

seq, timestamp, incident_id, remediation_id?, actor (SYSTEM | LLM | HUMAN:<id>), event_type, payload, payload_hash, prev_hash, hash. verify_audit_chain() detects tampering. No update or delete path exists.

C12. Incident lifecycle (enforced state machine)

States: DETECTED → INVESTIGATING → DIAGNOSED → PLAN_PROPOSED → AWAITING_APPROVAL → (APPROVED | REJECTED | EXPIRED | CANCELLED) → POLICY_VALIDATING → REVALIDATING → EXECUTING → (VERIFYING | EXECUTION_UNCERTAIN → RECONCILING) → (RESOLVED | RE_INVESTIGATING | ESCALATED | BLOCKED), plus NO_ACTION_REQUIRED, MANUAL_FIX_REQUIRED, AWAITING_FIX_CONFIRMATION, SUPERSEDED.

SUPERSEDED (Part N, re-triage): reachable only from BLOCKED, REJECTED, EXPIRED or CANCELLED, and, under Part N's "Healing set up after the diagnosis", also from MANUAL_FIX_REQUIRED, NO_ACTION_REQUIRED and AWAITING_FIX_CONFIRMATION, when a new incident for the same failed run replaces it. It is terminal; its plans never execute.

A transition table in core/remediation/ raises on illegal transitions. REJECTED, EXPIRED, CANCELLED, BLOCKED are terminal for that plan and never lead to execution. Every transition writes an AuditEvent.

C13. UniversalTriageReport

incident_id, pipeline_id, pipeline_name, platform, orchestrator, compute_engine, task_id, execution_id, platform_run_id, attempt_number, failure_category, failure_subcategory, confidence, confidence_basis, root_cause: Claim, primary_failure: Claim, contributing_causes[], downstream_symptoms[], evidence[], hypotheses[], rejected_hypotheses[], suggested_fix: Claim (human-readable; literal flag executed=false), remediation_class, remediation_confidence, remediation_confidence_basis, rerun_safety, rerun_safety_reason, rerun_safety_rule_trace, impact, affected_assets[], state_mechanism, available_capabilities, action_capabilities, capability_status, missing_evidence[], limitations[], tool_calls[], llm_mode (LIVE|MOCK), status (COMPLETE|INCOMPLETE_UNGROUNDED|INSUFFICIENT_EVIDENCE), incident_state, created_at, feedback_status, actual_root_cause, human_note, remediation_plan?, approval_status, healing_status, verification_status, verification_depth, investigation_cycles[]

suggested_fix is human-readable guidance. remediation_plan is the structured, possibly executable object (null for manual/no-action).

PART D: FAILURE TAXONOMY (exactly 14 top-level categories)
#	Category	Example subcategories
1	SOURCE_SCHEMA_DRIFT	column_missing, column_renamed, type_changed
2	DATA_QUALITY	rule_violation, null_spike, duplicate_keys, rejected_records
3	VOLUME_ANOMALY	row_count_drop, row_count_spike, empty_source
4	CODE_LOGIC_BUG	recent_change, unhandled_case
5	INFRASTRUCTURE	node_loss, cluster_terminated, disk_full
6	ORCHESTRATION_STATE	stuck_state, bad_checkpoint, scheduler_issue
7	UPSTREAM_DEPENDENCY	upstream_failed, source_unavailable, late_arrival
8	CONFIGURATION	missing_object, wrong_parameter, bad_connection_config
9	SECURITY_AUTHORIZATION	permission_denied, expired_credential
10	NETWORK_CONNECTIVITY	connection_refused, dns, timeout_network
11	RESOURCE_QUOTA	memory, quota_exceeded, throttling
12	CONCURRENCY	overlapping_run, lock_contention, write_conflict
13	TRANSIENT_RECOVERED	succeeded_on_retry
14	OTHER_UNKNOWN	(always valid)
PART E: DETERMINISTIC PRE-CLASSIFIER

Output per signal: raw_signal, normalized_signal, candidate_categories, needs_evidence. Never a final root cause. Raw text is always preserved.

Raw patterns	Normalized signal	Candidates
column not found, cannot resolve column, unresolved column, invalid column reference	SCHEMA_COLUMN_MISMATCH	SOURCE_SCHEMA_DRIFT, CODE_LOGIC_BUG, CONFIGURATION
permission denied, access denied, 403 forbidden	AUTHORIZATION_FAILURE	SECURITY_AUTHORIZATION
out of memory, OOM, memory limit exceeded	RESOURCE_MEMORY_FAILURE	RESOURCE_QUOTA, VOLUME_ANOMALY, CODE_LOGIC_BUG
connection refused, connection reset, unable to connect	NETWORK_CONNECTIVITY_FAILURE	NETWORK_CONNECTIVITY, INFRASTRUCTURE
timeout, timed out	TIMEOUT	NETWORK_CONNECTIVITY, RESOURCE_QUOTA, UPSTREAM_DEPENDENCY
table not found, object does not exist	MISSING_OBJECT	CONFIGURATION, SOURCE_SCHEMA_DRIFT, UPSTREAM_DEPENDENCY
quota exceeded, rate limit, throttled	QUOTA_EXCEEDED	RESOURCE_QUOTA
DQ gate failed, expectation failed	DQ_GATE_FAILURE	DATA_QUALITY
upstream_failed	UPSTREAM_FAILED	UPSTREAM_DEPENDENCY
duplicate key, unique constraint	DUPLICATE_KEY	DATA_QUALITY, CODE_LOGIC_BUG, CONCURRENCY, ORCHESTRATION_STATE
ImportError, ModuleNotFoundError, No module named, cannot import name	IMPORT_FAILURE	CODE_LOGIC_BUG, CONFIGURATION
return code -9, exit code 137, SIGKILL, a line reading only "Killed"	PROCESS_KILLED	RESOURCE_QUOTA (memory), INFRASTRUCTURE
No space left on device, ENOSPC, disk quota exceeded	DISK_FULL	INFRASTRUCTURE (disk_full), RESOURCE_QUOTA
certificate verify failed, CERTIFICATE_VERIFY_FAILED, SSLError, certificate has expired	TLS_FAILURE	CONFIGURATION (bad_connection_config), NETWORK_CONNECTIVITY, SECURITY_AUTHORIZATION
deadlock detected, could not obtain lock, lock wait timeout exceeded, LockNotAvailable	LOCK_CONTENTION	CONCURRENCY (lock_contention), INFRASTRUCTURE
The conn_id `x` isn't defined	UNDEFINED_CONNECTION	CONFIGURATION (missing_object)
Variable x does not exist	MISSING_VARIABLE	CONFIGURATION (missing_object)
worker lost, WorkerLostError, pod evicted, The node was low on resource	WORKER_LOST	INFRASTRUCTURE (node_loss), RESOURCE_QUOTA
detected as zombie, killed externally	ZOMBIE_TASK	ORCHESTRATION_STATE (scheduler_issue), INFRASTRUCTURE
the error code INVALID_PARAMETER_VALUE returned by a platform API the task called (e.g. Databricks)	INVALID_PARAMETER_VALUE	CONFIGURATION (wrong_parameter), CODE_LOGIC_BUG

INVALID_PARAMETER_VALUE (added 2026-11-09, from a real Databricks failure: "One of job_cluster_key, new_cluster, or existing_cluster_id must be specified") matches only that error code. An HTTP 400, "Bad Request", "must be specified" or any other wording alone never matches it (named test: test_a_bare_http_400_is_not_an_invalid_parameter_value). Like every row, it only proposes candidates; both are manual-fix categories, so it can never lead to an executable plan.

Each pattern also covers common real-world spellings of the same signal. A pattern only proposes candidates (the first is the default reading, with the subcategory in brackets); it never decides a category, a rerun or a plan.

Ambiguous signals must populate needs_evidence and trigger additional collection.

PART F: DETERMINISTIC RERUN SAFETY

The LLM never determines rerun safety.

Inputs: StateEvidence, TaskExecutionPolicy, target_write (NONE_CONFIRMED | COMMITTED | PARTIAL_CONFIRMED | PARTIAL_POSSIBLE | UNKNOWN), concurrency (NONE_CONFIRMED | OVERLAP_CONFIRMED | UNKNOWN), failure_stage (PRE_WRITE | MID_WRITE | POST_WRITE | UNKNOWN), DQ gate finding.

Ordering (most conservative wins): UNSAFE > UNKNOWN > SAFE_WITH_CONDITIONS > SAFE. Evaluate every applicable rule, record each in rerun_safety_rule_trace, return the most conservative.

Rule	Condition	Outcome
R1	COMMITTED and non-idempotent or idempotency unknown	UNSAFE
R2	COMMITTED and idempotent	SAFE_WITH_CONDITIONS
R3	PARTIAL_CONFIRMED and non-idempotent	UNSAFE
R4	PARTIAL_CONFIRMED and idempotent	SAFE_WITH_CONDITIONS
R5	PARTIAL_POSSIBLE and non-idempotent → UNSAFE; idempotency unknown → UNKNOWN	as stated
R6	OVERLAP_CONFIRMED and non-idempotent → UNSAFE; otherwise UNKNOWN	as stated
R7	Concurrency UNKNOWN	caps at SAFE_WITH_CONDITIONS at planning time (condition: confirm no concurrent run). At execution time the live check must resolve it; unresolved → BLOCKED.
R8	Target write UNKNOWN	UNKNOWN, except where the task has a valid owner idempotency declaration (F1): then SAFE_WITH_CONDITIONS, with a code-generated condition naming the declarer and date
R9	Applicable state mechanism UNAVAILABLE or UNKNOWN	UNKNOWN
R10	Mechanism unknown and write safety not otherwise proven	UNKNOWN
R11	DQ gate failed PRE_WRITE and retry supported	SAFE_WITH_CONDITIONS
R12	NONE_CONFIRMED write, idempotent, state unchanged or NOT_APPLICABLE (mechanism none)	SAFE
R13	No rule matched	UNKNOWN

Never: infer SAFE from FAILED status; treat unavailable state as unchanged; assume a watermark; infer state from an unrelated mechanism; treat an owner declaration as evidence.

F1. Owner idempotency declaration (amends R8 only)

R8 still applies except where the task has a valid owner idempotency declaration. Then an UNKNOWN target write gives SAFE_WITH_CONDITIONS instead of UNKNOWN, with the condition below. Nothing else in this Part changes.

What is declared. For one task of one pipeline, the owner states both of these:
- Same final state: running the task again leaves the target in the same final state whether the failed attempt wrote fully, partly or not at all. Examples that qualify: an INSERT OVERWRITE of the run's partition; a MERGE or upsert by a stable business key; a full refresh that rebuilds the whole table; a snapshot written to a path or table named by the run's date. Examples that do not: appending rows; inserting with generated keys; writing files with random or time-stamped names; incrementing counters.
- No external side effects that must not repeat: the task sends no email or alert, calls no payment or other non-idempotent API, publishes to no queue or topic (Kafka, SQS, Pub/Sub), triggers no other system, and writes no audit or ledger rows that a repeat would duplicate.
Both are explicit yes answers. "Don't know" never counts as a declaration. The onboarding and Register Pipeline text show these examples.

Valid only if every one of these holds when it is used (planning, approval and live re-validation):
- task_type is overwrite, upsert, full_refresh or snapshot. append, streaming, incremental_merge and validation_only are refused, as is write_mode append or unknown;
- the policy declares state_mechanism none. A task with any state mechanism (watermark, checkpoint, ... or unknown) is refused;
- the policy's idempotent is true. A declaration cannot sit beside "not idempotent" or "idempotency unknown";
- the task's safety-relevant policy fields are unchanged since the declaration. The declaration records a digest of exactly these: task_type, write_mode, idempotent, state_mechanism, concurrency_behavior, duplicate_risk and partial_write_risk. Other fields (retry_behavior, descriptions) are not part of it;
- it was made, or last re-confirmed, less than IDEMPOTENCY_DECLARATION_DAYS ago (default 90), and it is not revoked.
A declaration failing any of these counts as absent: R8 gives UNKNOWN, and the rule trace says why.

Time. Validity is decided with the server's injected clock, never a clock of its own. A declaration is valid from its declared (or last re-confirmed) time T until T + IDEMPOTENCY_DECLARATION_DAYS; at that instant and after, it has expired. A declaration dated after the clock's current time (a clock that moved backwards) counts as absent. Under the labeled DEMO CLOCK (FAKE AIRFLOW only: the demo date plus real elapsed time), a declaration does not expire within a demo session; the demo clock restarts at the demo date on every start, so a declaration made before a restart is dated after the restarted clock and counts as absent until re-confirmed. The DEMO CLOCK can never be used outside DEMO_MODE: the server refuses to start with it.

Only fills in UNKNOWN. The declaration is used only by R8, only when the target write is UNKNOWN. It is not idempotency evidence for any other rule: R1, R3, R5 and R6 still give UNSAFE, and R9 and R10 still give UNKNOWN, exactly as without it. The most conservative outcome still wins, so a declaration can never lift UNSAFE, or UNKNOWN from any rule but R8, and never yields SAFE.

Evidence over declaration. When the failed attempt's own evidence (for example the [triage] marker line) establishes the target write, R8 does not match and the declaration is not used. The result is exactly what it would be without the declaration, even when the evidence shows a write the declaration says is harmless (e.g. a possible partial write stays UNKNOWN). The trace records that the declaration was not used and why, and an IDEMPOTENCY_DECLARATION_IGNORED audit event names the task, the declaration and the evidence that established the write.

Condition. A plan whose rerun safety rests on a declaration carries this condition, generated by code from the declaration alone (same declaration, same text): "Rerun safety rests on an owner declaration, not on evidence: <declarer> declared on <date> (valid until <date>) that re-running task <task> gives the same final state after a full, partial or no write and has no external side effects that must not repeat. The failed attempt's write state is unknown." Like every condition it is part of the plan hash and must be acknowledged by the approver (L1, L5).

Changes void plans. Declaring, re-confirming or revoking a declaration, or changing any digested field of the task's policy, BLOCKS every unexecuted plan of that pipeline whose rerun safety used a declaration for that task (audited, reason "idempotency declaration changed"). A new plan needs a new triage (Part N re-triage). Live re-validation (L7) recomputes rerun safety with the declaration as it is at that moment, so an expired, revoked or invalidated declaration gives UNKNOWN there, and the plan is BLOCKED.

Who. Only an authenticated HUMAN principal with role ENGINEER or ADMIN may declare, re-confirm or revoke, through the endpoints in Part O. The declarer and the time come from the auth layer and the server clock, never from the request body. A declaration cannot be set or changed through POST /pipelines/register. Declare, re-confirm and revoke each write an audit event (IDEMPOTENCY_DECLARED, IDEMPOTENCY_RECONFIRMED, IDEMPOTENCY_REVOKED) naming the principal, the task, the policy digest and the validity dates.

PART G: DETERMINISTIC DIAGNOSTIC CONFIDENCE

The LLM may lower confidence, never raise it. Store confidence_basis listing each condition passed or failed.

HIGH: ≥2 supporting items from ≥2 categories; ≥1 HIGH-reliability item; no unresolved MEDIUM/HIGH contradiction; all supporting evidence CURRENT; no unavailable capability that would have tested the top rival hypothesis. A DAG_CODE_EXCERPT item (Part H) never counts toward these conditions: not as one of the items, not for a category, not as the HIGH-reliability item.
MEDIUM: one HIGH or two MEDIUM supporting items; contradictions only LOW reliability.
LOW: everything else, including any UNKNOWN root cause.

Remediation confidence is separate and defined in L4.

PART H: EVIDENCE MANAGEMENT
Freshness: every item tracks execution_id, attempt, timestamp, source, platform. Detect STALE, MISMATCHED_EXECUTION, MISMATCHED_ATTEMPT, UNRELATED_RUN. Useful old evidence is labeled HISTORICAL. Mismatched evidence never influences confidence. Never silently mix executions.
Huge logs: configurable max log bytes, evidence bytes, token limits; extract error region, stack trace, N surrounding lines, matching signatures; keep a reference to the original; never send unlimited logs to the LLM.
Primary vs symptoms: one primary failure per independent failed task; upstream_failed and skipped tasks are downstream symptoms (use dependency/lineage evidence). Multiple causes only with evidence.
Transient recovered: attempt 1 FAILED + attempt 2 SUCCESS → TRANSIENT_RECOVERED; preserve both attempts' evidence; remediation_class = NO_ACTION_REQUIRED. Never "retry again".
DQ failures are not automatically bugs. Check rule, severity, affected rows, rejected records, target writes, downstream impact. "The DQ gate appears to have worked as designed" is a valid conclusion → NO_ACTION_REQUIRED when no target corruption and bad records were quarantined; otherwise manual. A declared check task (L9a) never supplies that evidence: when the failed task is a valid declared check task, the report says "a declared check task failed: <task>, covering <tasks>" and the diagnosis is steered to DATA_QUALITY, but the class stays MANUAL_FIX_REQUIRED unless the evidence above exists. A declared failed check never produces an AUTOMATABLE plan. Rerun safety, the class and eligibility are otherwise unchanged.
Re-investigation: earlier-cycle evidence is retained and labeled HISTORICAL; each new cycle's evidence is CURRENT for that cycle.
Failing line from the DAG file (read-only). When the failed attempt's log has a Python traceback, the adapter may read the file that defines the DAG and keep a short excerpt around the failing line as evidence (content_kind DAG_CODE_EXCERPT, category STACK_TRACE). Only the read client (GET only, the read account) is used: one GET for the DAG's details (its file location; on Airflow 2 also its file token and last-parsed time) and one for the file. On Airflow 3 the DAG version comes from the failed task instance already read. Only that file can be read: Airflow serves the DAG's own file and never a module it imports. The file is treated as text: decoded as strict UTF-8 and checked with ast.parse only, never imported or executed.
- Which line. The traceback's frames are parsed up to a fixed cap (200 frames); a frame whose line number is not a positive integer is rejected. The excerpt is taken around the deepest frame whose file is the DAG's file (fileloc). When several frames are in the DAG's file, the deepest is shown and the label says so. When deeper frames are in another file (a library or a helper module), the label says "shows where the DAG file called <function> in <file name>". When no frame is in the DAG's file there is no excerpt, and the card says plainly: "The failing code is in <file name>, which Airflow does not show; only the DAG's own file can be read."
- Which version and label. Airflow 2 serves the file as it is now and prints the source line under each frame; the excerpt's line is compared with it. Equal: "matches the line Python printed". Different: "differs from the line Python printed: the file may have changed since the failure", followed by "(Airflow last parsed it at <time>)" when Airflow reports a last-parsed time; such an item is MISMATCHED and never influences confidence. Airflow 3 prints no source line; it serves the source it stored for the DAG version recorded on the failed task instance. Airflow can replace that stored source when the file changes without a new DAG version (seen live on 3.3.2: editing a function body kept version 1 and replaced its source), so nothing confirms the excerpt is the code that failed. It is labelled "source stored for DAG version <N>; Airflow can replace it when the file changes without a new version, so it may not be the code that failed", never "matches", and it is always MISMATCHED: it never influences confidence. If that version cannot be read there is no excerpt (no fallback to the latest). No label ever says the excerpt is the code that ran. Reliability is MEDIUM at most, and the item never counts toward the HIGH confidence conditions (Part G).
- Limits (fixed in code). The excerpt is the line plus 5 lines either side: at most 11 lines and 2,000 bytes. Only the excerpt is stored, never the file. A file over 512 KB or 10,000 lines, not strict UTF-8, containing NUL bytes, rejected by ast.parse, or shorter than the frame's line number gives UNAVAILABLE with the reason (fail closed). A read failure or an unreadable file gives UNAVAILABLE and never stops the triage.
- Secrets. Before anything else sees it, the excerpt is scrubbed by rules for code, on top of the Part M scrubber: values assigned to names that suggest a secret (password, secret, token, key, credential, dsn, conn and similar), including dictionary entries, headers, f-strings and environment-variable fallbacks; connection strings in URL or key=value form; long high-entropy and base64-like string literals. Scrubbing is heuristic: it cannot recognise every secret, which is one reason the model does not see code by default. If secrets make up most of the excerpt it is UNAVAILABLE ("the excerpt is mostly secret"). PII masking follows, then the prompt-injection scan, on the scrubbed text.
- The LLM. The excerpt is sent to the model only when SEND_CODE_EXCERPT_TO_LLM=true (default false) and the connection's LLM consent is on (B3), only scrubbed, masked and delimited as untrusted evidence, and never when the injection scan flagged it. People see it on the card and the Evidence Explorer whether or not the model does.
- Machine-readable, not a log. Rules that expect a log line or a traceback (the pre-classifier, the [triage] marker, the final error, transient and fix detection, cause-cleared evidence, the stack-trace reading) ignore DAG_CODE_EXCERPT items; code text can never satisfy them.
- Display. The card, the Evidence Explorer (grouped as DAG code, apart from logs) and the downloaded report show the excerpt as inert plain text with the file name, line number and label. Nothing in it is rendered as markup or a link, or acted on. The card says where the error occurred; it never claims to know the fix.
- Effect. It is evidence only. It never changes rerun safety, the class, the selector, a plan or its hash.
PART I: INVESTIGATION LOOP

The LLM acts as an investigator and receives only sanitized, delimited evidence. It must: inspect candidate signals → generate hypotheses → identify missing evidence → choose from the capability-filtered, read-only allowlist → evaluate returned evidence → confirm/reject/revise → stop when sufficient.

Max 5 investigative tool calls per investigation cycle. Initial context collection does not count. Deduplicate repeated requests. If insufficient → root cause UNKNOWN.
The LLM cannot select unavailable tools, create tools, execute mutation tools, override safety, override deterministic confidence, or invent evidence. Tool names outside the allowlist and malformed output are rejected.
Record every step as Hypothesis → Tool → Evidence → Decision.
A failed healing attempt starts a new cycle with its own 5-call budget, bounded by MAX_HEALING_CYCLES (default 2) per incident.
PART J: AIRFLOW ADAPTER (read side)
Real integration via REST (httpx) when credentials exist; AIRFLOW_API_BASE_URL and AIRFLOW_API_VERSION configurable. Do not guess endpoints: inspect the target version's OpenAPI spec and write contract tests against recorded fixtures.
Provides: failure normalization; get_capabilities(); get_run_output (task logs), get_run_history, get_task_state, get_pipeline_state, get_configuration, get_upstream_status, get_downstream_status; other read-only capabilities where practical.
Uses only AirflowReadClient (GET only).
No credentials → DEMO MODE with clearly labeled mock fixtures and the fake Airflow server (Part R).
PART K: INVESTIGATION TOOL REGISTRY (read-only)

Tools: get_run_output, get_run_history, get_task_state, get_pipeline_state, get_schema, compare_schema, get_row_counts, get_data_quality_results, get_transaction_history, get_state, get_code_changes, get_lineage, get_upstream_status, get_downstream_status, get_infrastructure_events, get_configuration, get_permissions.

Each declares: name, description, input schema, output schema, read_only=True, required capability.

Enforcement:

Registering a tool with read_only=False, or a name beginning with a mutation verb (create, insert, update, delete, merge, drop, alter, truncate, run, rerun, retry, trigger, restart, clear, set, write, grant, revoke, pause, unpause, approve, execute, heal, remediate), raises at import time.
LLM-facing allowlist = registry ∩ adapter capabilities. Unsupported → record UNAVAILABLE; never call; never fabricate.
A test asserts the LLM-facing registry contains zero action names.
PART L: HEALING (APPROVAL-CONTROLLED)
L1. Remediation classes and eligibility

remediation_class is shown on every report:

Class	Meaning
AUTOMATABLE	Executable plan exists; approval required.
MANUAL_FIX_REQUIRED	A human must fix the cause first. No executable plan.
NO_ACTION_REQUIRED	Nothing is broken (recovered, or a gate worked as designed).
BLOCKED	Would be automatable but is unsafe or unprovable (e.g. rerun safety UNSAFE/UNKNOWN).

Classification (deterministic, in core/remediation/):

Failure	Diagnosis	V1 result
Transient task failure, cause cleared	any	AUTOMATABLE → retry after approval
Task stuck / scheduler issue, cause cleared	any	AUTOMATABLE → retry after approval
Network / transient infra / throttling, cause cleared	any	AUTOMATABLE → retry after approval
Upstream failure, upstream now succeeded	any	AUTOMATABLE → retry after approval
Concurrency, overlapping run finished	any	AUTOMATABLE; overlapping run still active → BLOCKED
Transient recovered (attempt 2 succeeded)	any	NO_ACTION_REQUIRED
DQ gate worked as designed	any	NO_ACTION_REQUIRED
Schema drift, code bug, bad transformation, config, permission, data corruption	any	MANUAL_FIX_REQUIRED
Data quality violation with target corruption or unquarantined bad data	any	MANUAL_FIX_REQUIRED
Volume anomaly	any	MANUAL_FIX_REQUIRED
Unknown failure	low	MANUAL_FIX_REQUIRED (no plan)
Automatable category but rerun safety UNSAFE or UNKNOWN	any	BLOCKED
Unsafe partial write, non-idempotent committed write	any	BLOCKED
Automatable category but remediation confidence LOW	any	MANUAL_FIX_REQUIRED

Cause-cleared evidence (required for AUTOMATABLE). At least one CURRENT evidence item, collected after the failure time, showing the cause has changed. Examples by category: NETWORK/INFRASTRUCTURE: a later successful task sharing the same connection, pool or queue; UPSTREAM: the upstream task/DAG run now success; CONCURRENCY: the overlapping run reached a terminal state; ORCHESTRATION_STATE: the task instance state is stuck while newer runs of the DAG schedule normally. These ids go in cause_cleared_evidence_ids. Without them the class is MANUAL_FIX_REQUIRED.

Cause-cleared basis. Every cause-cleared item records a basis, DIRECT or INFERRED. Deterministic adapter code sets it when the evidence is collected, from what was observed. The LLM never sets, changes or sees it as an instruction. An item whose basis is missing or unrecognised is treated as INFERRED; this includes all evidence from the Generic adapter and manual uploads.
- DIRECT: it observes the failed thing itself or the exact thing it depended on:
  - the overlapping run reached a terminal state;
  - the same task succeeding in a later run (fix confirmation, L10);
  - the upstream task or DAG run now succeeded, but only for a declared dependency (an upstream task in the DAG's own dependency graph, or a dependency declared at pipeline registration). Any other "upstream" observation is INFERRED.
- INFERRED: it observes something else that shares a resource with the failed task and concludes the cause cleared (other tasks in the same pool, queue or connection succeeding after the failure).

An INFERRED item's reliability is capped at MEDIUM, so it can never meet the HIGH remediation-confidence rule (L4). A plan whose cause_cleared_evidence_ids include an INFERRED item carries the approver condition "The cause is inferred to have cleared from other tasks sharing <resource>; <what was checked about the failed task itself>". The second part states only what the adapter read: that <task> itself succeeded in N later run(s) (naming them), or that no later success of <task> was found among the N later run(s) of it read (at most W are read; W is 25 on Airflow), or that this was not checked. It never makes a claim the reads cannot support. The condition text is generated by code from the basis alone, never by the LLM. Every condition, whatever its source (rerun-safety rule, INFERRED basis, or a fix confirmed by a later run), must be acknowledged individually by the approver before approval is valid (L5). Conditions are part of the plan hash, so the basis is bound to the approval. Evidence items are immutable after collection, so neither a basis nor a reliability can change once recorded. The Remediation panel shows each cause-cleared item with its basis.

Rerun-type actions are always blocked when rerun_safety is UNSAFE or UNKNOWN. There is no override in V1.

L2. Action model (exactly two V1 actions)

Intent-level actions, mapped internally to exact Airflow operations:

Action	Recovery scope	Airflow operation (internal mapping)	Default risk
RETRY_FAILED_TASK	FAILED_TASK	Clear the enumerated failed task instance(s) in the existing DAG run (only_failed)	MEDIUM
RETRY_FAILED_DAG_RUN	FAILED_DAG_RUN	Clear the enumerated failed task instances of the existing failed DAG run (only_failed)	MEDIUM

Both recover the same failed execution. Neither creates a new DAG run.

RecoveryScope is restricted to FAILED_TASK and FAILED_DAG_RUN. DAG and PIPELINE scopes do not exist in V1. A plan approved for one failed task can never execute against the entire DAG: the executor operates only on the plan's enumerated task_instances_to_clear, and approval is bound to incident + plan hash + action + target + scope.

Deterministic risk level: MEDIUM baseline; LOW if environment is non-production and scope is FAILED_TASK; HIGH if environment is production and scope is FAILED_DAG_RUN. HIGH requires HIGH_RISK_APPROVALS distinct approvers (default 2).

Rollback: clearing cannot be undone by the system. rollback_description must say so honestly and state the mitigations (enumerated scope, pre-checks, verification).

Forbidden, must not exist anywhere in the codebase: triggering a new DAG run, pausing/unpausing DAGs, marking tasks or runs success/failed, deleting DAG runs or metadata, setting Variables/Connections, editing DAG code, running SQL or DML, writing XCom, Git operations, modifying checkpoints/watermarks/offsets, acting on any DAG other than the incident's, shell execution. The ActionRegistry contains exactly the two actions above; adding a third requires a spec change.

ActionSpec: name, description, parameter_schema, risk_function, mutating=true, requires_approval=true (immutable), rollback_description, eligible_categories, required_action_capability, precondition_checks. Registering with requires_approval=False raises.

L3. Deterministic action selection and the planner

Selection is code in core/remediation/selector.py:

Compute the set of primary failed task instances in the incident's DAG run (cascade symptoms are those in upstream_failed whose upstream chain leads to a primary failure).
Exactly one primary failure → RETRY_FAILED_TASK, scope FAILED_TASK; task_instances_to_clear = the primary instance plus its cascade symptoms (downstream, same run, in failed or upstream_failed state).
More than one independent primary failure in the same run → RETRY_FAILED_DAG_RUN, scope FAILED_DAG_RUN; task_instances_to_clear = all failed/upstream_failed instances in that run.
Tasks in success are never in the list. If the DAG run is not in a failed state, or any observed state cannot be read → no plan (BLOCKED).
Mapped tasks: enumerate each failed mapped instance with its map_index.

The LLM planner (agent/remediation.py) receives the deterministic selection as data and writes only: the rationale reason (a grounded Claim), expected_effect, and plain-language conditions text. It may recommend downgrading to manual; it cannot change action, scope, target, parameters, or the task list. Output that attempts to is rejected.

Do not re-propose an action with an identical signature (action + target + task list) that already failed in this incident unless new CURRENT evidence supports it.

L4. Remediation confidence (deterministic, separate from diagnostic confidence)

Computed in core/reasoning/. The LLM may lower it, never raise it. Store remediation_confidence_basis.

HIGH: diagnostic confidence HIGH; rerun_safety == SAFE; cause_cleared_evidence_ids contains a HIGH-reliability CURRENT item with basis DIRECT (an INFERRED item is capped at MEDIUM, L1); the same action has not previously failed in this incident; no unavailable capability that would have tested whether the cause cleared.
MEDIUM: diagnostic confidence ≥ MEDIUM; rerun_safety ∈ {SAFE, SAFE_WITH_CONDITIONS}; cause-cleared evidence present (any reliability ≥ MEDIUM); same action has not previously failed.
LOW: everything else.

When rerun safety rests on an owner idempotency declaration (F1), remediation confidence is capped at MEDIUM: a declaration alone never yields HIGH.

Only MEDIUM or HIGH may yield an AUTOMATABLE plan. LOW → MANUAL_FIX_REQUIRED. The report and UI show root-cause confidence, remediation confidence, and rerun safety side by side.

L5. Approval

Authentication. security/auth.py defines AuthProvider.authenticate(request) -> Principal | None with Principal{principal_id, principal_type (HUMAN|SERVICE), roles, auth_method}.

DemoAuthProvider: fixed demo principals (e.g. demo-engineer, HUMAN, role PIPELINE_ENGINEER/APPROVER), selected by a demo header. Constructing it raises at startup if HEALING_EXECUTION_MODE=LIVE or DEMO_MODE=false.
TokenAuthProvider: real implementation using hashed bearer tokens stored in the database, with a CLI command to create principals. The design must allow an OIDC provider to be added later without touching approval code.
The approval API never accepts an identity from the request body. decided_by comes only from the authenticated principal. Any approved_by field in a body is ignored and logged as suspicious.
Roles: VIEWER, ENGINEER (run triage, feedback, fix attestation, manual close), APPROVER (approve/reject), ADMIN (kill switches, config, principals). A pipeline has approver_ids; the approver must hold APPROVER and be listed there. The ADMIN role alone never allows approving, and there is no break-glass path (A8). approver_ids may list only enabled HUMAN principals that hold APPROVER: saving a registration that lists anything else is refused with the reason, and the same check runs again at approval. SERVICE principals (including the agent) can never approve. These rules apply in every execution mode, DRY_RUN included.

Approver lists.
- An ADMIN may add themselves to a pipeline's approver_ids only if they also hold APPROVER.
- Every change to approver_ids is audited (APPROVERS_CHANGED) with who made it, who was added and who was removed, and self_added=true when the person making the change added themselves.
- When an ADMIN adds themselves, a notice is also sent through the configured channel (Part Q).
- An approver added after a diagnosis cannot approve that incident's plan (I22). The Solution card and the approve refusal then say: "You were added as an approver after this diagnosis: diagnose the run again to approve."
- The ADMIN role is never itself a ground for approval: only a principal holding APPROVER, and listed in approver_ids in the registration at diagnosis and the one saved now, approves.

Distinct people for HIGH risk. The HIGH_RISK_APPROVALS approvals of one plan must come from distinct principals, and the server must not count two approvals that the same person could have arranged through accounts:
- no two counted approvers may have received the APPROVER role from the same principal;
- no counted approver may have created another counted approver's account or given them APPROVER;
- each principal records who created it and who last gave it each role. These come from the auth layer, or "operator (CLI)" for the CLI.
A plan that does not meet this waits for another approver, as when too few have approved. The agent cannot prove that two accounts belong to two different people. This rule stops one ADMIN from creating two approver accounts and approving alone. Grants made with the CLI are the operator's, are audited (I25), and are covered by A8, not by this rule.
The approve response and the plan's panel say when an approval was recorded but does not count, and why (both approvers received APPROVER from the same principal, naming it; or one created the other or gave them APPROVER), and that a further approval must come from an approver whose APPROVER was given by someone else: another HUMAN ADMIN, or the operator with the CLI. This is shown only; it changes no count. Named test: test_an_approval_that_does_not_count_says_why.

Binding. The approval request carries plan_version, the hash the engineer saw (for stale-view detection → HTTP 409 on mismatch), and conditions_acknowledged. The server recomputes the hash from the persisted plan and stores its own value in the ApprovalRecord.

Rules.

Each condition in conditions[] must be acknowledged.
HIGH risk needs HIGH_RISK_APPROVALS distinct approvers.
Expiry (expires_at = created + APPROVAL_TTL_MINUTES) is checked at execution time, not only by a sweeper: if now >= expires_at → EXPIRED → BLOCKED.
Reject and cancel are always available and record a reason. Approval is single-use. Plan edits void approvals.
Approval can occur only through the authenticated UI/API. Notifications never carry links that approve without authentication.
A pipeline with healing_enabled=true must list at least one approver in approver_ids. Registration is refused otherwise, and the UI says so before saving.
Approval is refused, with a clear reason, while the pipeline lists no approvers; this applies to ADMINs too, and nothing is recorded as approved. Reject and cancel stay available: they are allowed to a HUMAN APPROVER listed in the registration at diagnosis or the one saved now, and to an ADMIN, and are never refused because a registration lists no approvers (stopping a plan is always allowed). Named test: test_reject_allowed_to_an_approver_listed_now_when_none_was_listed_at_diagnosis.
Approval is also refused while policy would block the plan: global or pipeline healing off, healing or an action turned on only after the diagnosis, the action not allowed, healing halted, a task policy changed since the diagnosis, the environment now giving the plan a higher risk than its own, or a declared upstream dependency the plan rests on no longer declared (I22). The approve endpoint itself refuses, whatever the UI shows: HTTP 409 with a plain reason naming each cause; no approval record and no audit event are written; the number of approvals a plan requires is never lowered. Reject and cancel stay available. The UI shows the same reasons and disables approval instead of asking anyone to approve such a plan. Policy (L6) and live re-validation (L7) still check everything at execution time.
An approval counts only when its principal holds APPROVER and is listed in approver_ids, in the registration at diagnosis and the one saved now (I22). The approval service, policy validation (L6) and live re-validation (L7) apply this same rule, so an approval that was accepted is never then counted as invalid. An approval recorded under the former ADMIN break-glass rule no longer counts: its plan is BLOCKED at policy or live re-validation, never executed. Reject and cancel stay available to listed approvers and to ADMINs (stopping a plan is always allowed), and HALT stays ADMIN-only (L11).
L6. Policy validation (actions/policy/, deterministic)

All must pass, else BLOCKED with block_reason:

Global HEALING_ENABLED and the pipeline's healing_enabled are true; action ∈ pipeline allowed_actions; the pipeline lists at least one approver (approvers_configured, which also catches registrations saved before L5 required it).
Action ∈ ActionRegistry and the adapter declares the required action capability.
Remediation class is AUTOMATABLE; remediation confidence ∈ {MEDIUM, HIGH}; rerun safety ∈ {SAFE, SAFE_WITH_CONDITIONS}.
Risk-level approval count satisfied, counting approvals by the distinct-people rule of L5. Each counted approval's principal holds APPROVER now and is listed in approver_ids at diagnosis and now; the ADMIN role is not a ground for approval.
Limits: ≤ MAX_HEALING_CYCLES per incident chain (an incident and every incident it supersedes, Part N); ≤ MAX_ACTIONS_PER_DAG_PER_HOUR across all incidents of the DAG; len(task_instances_to_clear) ≤ MAX_TASKS_CLEARED.
In LIVE, the write-credential conditions of B5 ("Write credentials in LIVE") hold.
Parameters valid and bound to the incident: dag_id/dag_run_id/task_ids belong to the incident; IDs match strict patterns before use in URLs; scope matches action.
Registration at diagnosis and now (I22). Every registration-derived check here, in approval (L5) and in live re-validation (L7) uses both the pipeline registration the incident was diagnosed under and the one saved now, and both must allow the plan: healing_enabled true in both; the action allowed in both; the approver listed in both; the riskier environment counts, and a plan whose risk would now be higher than its own is BLOCKED (diagnose again), never executed on the lower-risk approval; a task whose policy differs in any of the seven F1 digest fields counts as unknown, so rerun safety is UNKNOWN; a declared upstream dependency that the plan's cause-cleared evidence rests on must be declared in both; a pipeline no longer registered counts as healing off. The diagnosis-time copy alone is never used. An unreadable registration → BLOCKED (Rule 7). Saving a registration BLOCKS every unexecuted pending or approved plan of that pipeline whose diagnosis-time registration is now stale, i.e. something it relies on was narrowed, or healing, an action, a task policy or an upstream dependency it could not use was changed (audited PLAN_VOIDED_REGISTRATION_CHANGED, incident BLOCKED), so the run can be diagnosed again (Part N). Adding an approver alone does not.
L7. Live-state re-validation (actions/revalidation/, read-only, immediately before execution)

Using the read client, require all of:

Persisted plan hash recomputed and equal to the approval record's hash; approval APPROVED, unexpired, unconsumed; approver principal still holds the role.
The DAG run is still in the failed state; every enumerated task instance is still in its observed state and the same try number; nobody already cleared or reran it.
The live set of failed/upstream_failed instances for the scope equals the approved enumerated list exactly. Any difference (more, fewer, different) → BLOCKED. Never "adjust" the plan.
No newer or overlapping active run that the task's concurrency policy forbids; if concurrency cannot be determined → BLOCKED.
rerun_safety recomputed from fresh state still permits the action (e.g. SAFE → UNKNOWN means BLOCKED).
Machine-checkable conditions are still true; human-acknowledged conditions were acknowledged.
Kill switches and execution mode are valid.
The registration checks of L6 pass again, with the registration (at diagnosis and now, I22) and the halt flag re-read at this moment.
In LIVE, the write-credential conditions of B5 hold, with the credential version and write-access status re-read and the credentials resolved and fingerprinted at this moment.

Any error, timeout, or unreadable state → BLOCKED + audit event (Rule 7).

L8. Executor (actions/executor/)

Single entry point execute_approved(plan_id):

Load persisted plan; recompute hash; run L6 then L7.
Write-ahead: atomically (compare-and-set) transition execution_status NOT_EXECUTED → QUEUED, generate action_execution_id, set idempotency_key = SHA-256(incident_id ‖ plan_hash), consume the approval, and persist all of it before any HTTP call. A second call cannot pass the compare-and-set, so a plan executes at most once.
Mode: DRY_RUN (default) records "would have cleared X" and the dry-run listing, leaves executed=false, execution_status=NOT_EXECUTED; LIVE dispatches via AirflowActionClient.
Pre-dispatch credential check (LIVE). After the write-ahead step and immediately before the first request to Airflow, the executor resolves the connection's write credentials again and compares the credential version and fingerprint with those recorded in the approval. Any difference, or any failure to resolve, gives BLOCKED and sends no request (the write-ahead record stays, so the plan can never be retried). A credential replaced between live re-validation and dispatch is caught here.
Transition to RUNNING; dispatch only the enumerated task instances; record the response.
Never auto-retry a mutating call.
Ambiguous outcome (timeout, connection drop, unparseable response, process crash): set UNCERTAIN and do not resend. Reconcile by reading Airflow state (RECONCILE_ATTEMPTS × RECONCILE_INTERVAL_SECONDS): if the enumerated instances show evidence of the clear (new try number, state reset, queued/running/success after the clear) → treat as dispatched and proceed to verification; if unchanged or unreadable → ESCALATED for a human decision. Any new attempt needs a new plan version, a new hash, and fresh approval.
On startup, any plan found in QUEUED, RUNNING, or UNCERTAIN is reconciled, never re-dispatched.
Every step writes an AuditEvent. Exceptions → FAILED or BLOCKED, never silent partial success.
L9. Verification (actions/verification/)

After a LIVE dispatch, poll with the read client every VERIFY_POLL_SECONDS up to VERIFY_TIMEOUT_SECONDS:

VERIFIED: the cleared task instances reach success and the DAG run reaches success (or all remaining tasks are as expected).
RECOVERY_FAILED: any enumerated instance reaches failed or upstream_failed.
INCONCLUSIVE: still running or unreadable at timeout. Extend once, then escalate. INCONCLUSIVE never closes the incident.

verification_depth: STATE_ONLY by default; STATE_AND_DATA_CHECKS when row-count or DQ capabilities exist and are checked. A task reaching success does not prove the data is correct. State this limitation in the README and UI; it is a known V1 limitation.

L9a. Declared check tasks (data checks for verification)

What is declared. For one pipeline, the owner declares that a task of the same DAG is a check task: it reads the data written by named tasks of that DAG (the covered tasks), writes nothing to any target, and fails when the check fails. Each statement is an explicit yes; "don't know" is never a declaration.

Valid only if every one of these holds when it is used (at verification, and at diagnosis):
- the check task's policy has write_mode none (validation_only);
- the check task exists in the DAG, and each covered task is upstream of it in the DAG's own graph (read from the orchestrator at use, GET only);
- the check task's safety-relevant policy fields (the seven F1 digest fields) are unchanged since the declaration;
- it was made or last re-confirmed less than CHECK_DECLARATION_DAYS ago (default 90; the same clock rules as F1), and it is not revoked.
A declaration failing any of these counts as absent, and the verification result says why.

Who. Only an authenticated HUMAN principal with role ENGINEER or ADMIN may declare, re-confirm or revoke, through the endpoints in Part O. The declarer and the time come from the auth layer and the server clock, never from the request body. A declaration cannot be set through POST /pipelines/register, and re-registering or re-importing a pipeline (including from Connect Airflow) never drops or changes its declarations. Each action writes an audit event (CHECK_TASK_DECLARED, CHECK_TASK_RECONFIRMED, CHECK_TASK_REVOKED) naming the principal, the check task, the covered tasks, the policy digest and the validity dates.

Invalidation. A declaration never makes anything executable, and it is not part of any plan or its hash: the selector, the plan and the plan hash are unchanged by this section. Declaring, re-confirming, revoking, or changing the check task's policy therefore voids no plan. Verification uses the declaration as it stands at that moment and records which one it used, or why none counted.

Use at verification (amends L9). After a LIVE dispatch, the check applies only when the cleared set contains at least one covered task; a clear set with no covered task does not require it. For each valid declared check task that covers a cleared task:
- The check counts only through its instance in the same DAG run, and only when that instance has a try number or start time after the dispatch. A success from before the dispatch never counts.
- VERIFIED additionally requires that this instance reaches success. verification_depth is then STATE_AND_DATA_CHECKS, and the result says "a declared check task succeeded: <check task> (declared by <declarer> on <date>)". It never says the data is correct.
- RECOVERY_FAILED if the instance reaches failed or upstream_failed after the dispatch, even when every cleared task succeeded.
- INCONCLUSIVE if the instance is skipped, still running or unreadable at the timeout (extended once, then escalated, as in L9). Skipped is never success.
- INCONCLUSIVE if the check task is not in the plan's enumerated list and has not run again after the dispatch: the plan did not include the check, so it cannot confirm the data. The selector is not changed to add it.
With no valid declared check task covering a cleared task, verification_depth stays STATE_ONLY, with the existing caveat.

Display. The verification panel lists the covered tasks and the check task, and shows "a passing check does not prove data correctness" every time a check is shown.

A declaration is not evidence of correctness. It describes what a task does, as Part F treats owner statements. A check succeeding shows only that the owner's own check passed; the result and the UI say exactly that.

L10. Re-investigation, manual-fix loop, cycle limit
VERIFIED → RESOLVED.
RECOVERY_FAILED → new investigation cycle. The failed remediation is context, not evidence of cause; new logs are fresh evidence; earlier evidence is HISTORICAL. After MAX_HEALING_CYCLES (default 2) → ESCALATED with the full trail. Never retry, retry, retry.
Manual-fix path: for MANUAL_FIX_REQUIRED, the engineer fixes the cause outside the system, then calls POST /incidents/{id}/fix-applied with a note. This is recorded as user-provided evidence (MEDIUM reliability, an attestation, not proof). The agent re-collects fresh evidence (e.g. schema now compatible) and may then propose an AUTOMATABLE rerun plan, which goes through the complete approval path.

Fix confirmation by a later run. A later successful run of the failed task counts as confirming the fix only if all of these hold:
- it is a different run that started after the failure;
- the newest later run of that task did not fail;
- its date is on or after the failed run's date, compared like with like. If both runs have a logical date, compare logical dates. Otherwise, if both have a run_after (Airflow 3), compare run_after. Otherwise the date is unreadable.

A run whose date is earlier (e.g. a backfill of an older interval), or is unreadable, does not count. The re-check says which case applied. The adapter reads at most 25 later runs of the failed task (the same window the L1 condition states) and, for each later success among them, that run's id, date, date source (logical_date or run_after) and run type, read-only.

A later run confirms the fix in another interval, not in the failed one. So as cause-cleared evidence it is capped at MEDIUM reliability, and a rerun plan resting on it is at most MEDIUM remediation confidence.

Every rerun plan that rests on a confirmed fix carries the approver condition, generated by code: "The later run <run id> (<run type>, <date source> <date>) confirms the fix, not the original interval (<date source> <failed run's date>); re-running the failed run processes that interval again." It is acknowledged like any other condition (L1, L5). The approver sees the run id, date, date source and type.

L11. Kill switches and modes

HEALING_ENABLED (global), per-pipeline healing_enabled, HEALING_EXECUTION_MODE, and POST /admin/healing/halt which blocks every pending plan immediately. Defaults per Rule 6.

L12. Healing invariants (each requires a named test)
I1 The executor is never invoked without an APPROVED, unexpired approval whose recorded hash equals the hash recomputed from the persisted plan.
I2 Only authenticated HUMAN principals with the right role (and pipeline approver membership) can approve; SERVICE principals cannot; identity in a request body is ignored.
I3 The LLM-facing registry has zero mutating tools; agent/ and tools/ cannot import actions/; core/remediation/ has no execution capability.
I4 REJECTED, EXPIRED, CANCELLED, BLOCKED plans never execute.
I5 Plan edits void approvals.
I6 A plan executes at most once (write-ahead + compare-and-set + idempotency key).
I7 UNSAFE or UNKNOWN rerun safety blocks.
I8 Live-state re-validation runs before every execution; any change blocks (including SAFE → UNKNOWN).
I9 Kill switches and the DRY_RUN default are honored; DRY_RUN never calls a mutating endpoint.
I10 Every state transition writes a hash-chained audit event; tampering is detected.
I11 Healing cycles and action rates are bounded.
I12 Only the two V1 actions exist; no cross-DAG target is possible; DAG/PIPELINE scope is impossible.
I13 The executor recomputes the plan hash itself and rejects a mismatch.
I14 DemoAuthProvider cannot start under LIVE mode.
I15 An ambiguous dispatch is never automatically resent.
I16 Executed task set == approved enumerated set == live set; tasks in success are never cleared.
I17 LOW remediation confidence never yields an executable plan; the LLM cannot make a plan executable or broader.
I18 Fail closed: each of {Airflow unavailable, approval lookup failure, hash mismatch, unreadable state, unknown concurrency, auth provider failure} → BLOCKED (parameterized test).
I19 Cause-cleared basis and fix confirmation (L1, L10). Each of these requires a named test:
- INFERRED evidence never yields HIGH remediation confidence;
- a missing or unrecognised basis is treated as INFERRED, including all Generic-adapter evidence;
- the condition text is generated deterministically from the basis or the later run (same input gives the same text; LLM output cannot change it);
- evidence (basis and reliability included) cannot be altered after collection;
- every condition, from every source, must be acknowledged before approval is valid;
- a backfill of an older interval does not confirm a fix;
- a later run with an unreadable date does not count;
- dates are compared like with like (logical_date with logical_date, run_after with run_after);
- a fix confirmed by a later run never yields HIGH remediation confidence, and its plan always carries the "confirms the fix, not the original interval" condition.
I20 Re-triage of a failed run (Part N). Each of these requires a named test:
- a legacy pending plan, resting on evidence with no recorded digest, re-triaged: the plan is BLOCKED, the old incident becomes SUPERSEDED, and a new, approvable incident with digested, freshly collected evidence opens;
- healing off, then enabled, then re-triage: a new incident with a new plan;
- repeated re-triage cannot create unlimited incidents: refused once the chain would exceed MAX_HEALING_CYCLES;
- a superseded incident's plan never executes, before or after superseding;
- an open incident (any state other than BLOCKED, REJECTED, EXPIRED, CANCELLED) still deduplicates.
- test_healing_set_up_after_diagnosis_allows_diagnose_again_with_its_own_budget (MANUAL_FIX_REQUIRED, and a pending plan diagnosed with healing off; the new incident starts at cycle 1 and its plan can be approved);
- test_diagnose_again_after_setup_needs_a_change_and_nothing_approved_or_executed (no change: deduplicates; an approval or an execution in the chain: the old rules apply);
- test_write_access_saved_after_diagnosis_counts_as_a_setup_change.
I21 Owner idempotency declaration (F1). Each of these requires a named test:
- "don't know" or a missing yes for either statement (same final state; no external side effects) is not a declaration;
- only overwrite, upsert, full_refresh and snapshot tasks with state_mechanism none and idempotent true can be declared; append, streaming, any other task type, write_mode append or unknown, and any state mechanism are refused;
- the declaration fills in only R8's UNKNOWN: with it, R1, R3, R5 and R6 still give UNSAFE and R9 and R10 still give UNKNOWN, and the result is never SAFE;
- the condition text is deterministic (same declaration, same text), is part of the plan hash, and declaring, re-confirming, revoking or changing the task's policy BLOCKS existing unexecuted plans that used it;
- with an injected clock, a declaration is valid one second before its expiry and counts as UNKNOWN at its expiry and one second after, at planning and at live re-validation; the DEMO CLOCK cannot be used outside DEMO_MODE;
- a declaration revoked or expired between approval and execution BLOCKS the plan at live re-validation;
- remediation confidence is never HIGH when rerun safety rests on a declaration;
- declare, re-confirm and revoke are audited and allowed only for HUMAN ENGINEER or ADMIN principals; identity in the body is ignored, and POST /pipelines/register cannot set a declaration;
- when the failed attempt's marker evidence establishes the write state, the declaration is not used, the result equals the result without it (including a possible partial write that stays UNKNOWN), and an IDEMPOTENCY_DECLARATION_IGNORED audit event is written.
I22 Pipeline settings changed after a diagnosis (L5, L6, L7, L11). Each of these requires a named test:
- the pipeline's healing switch turned off after a diagnosis, before approval or between approval and execution, BLOCKS and sends no mutating request; turned on after a diagnosis, it does not make that incident's plan executable;
- an action removed, or an approver removed, after a diagnosis blocks the plan; an approver added after a diagnosis cannot approve that incident;
- "policy differs" means a difference in exactly the seven F1 digest fields; a changed task policy counts as unknown, so the live re-check BLOCKS; an F1 declaration is checked against that policy; a declaration made after a diagnosis does not make that incident's plan executable;
- an environment made riskier after a diagnosis BLOCKS (at policy or at the live re-check) and never executes on the lower-risk approval;
- a declared upstream dependency the plan rests on that is no longer declared BLOCKS;
- the halt flag is re-read at the live re-check; the global switch and execution mode are the running configuration;
- a registration that cannot be read, for any error type, at policy or at the live re-check, ends BLOCKED before dispatch, never UNCERTAIN; at approval, nothing is recorded;
- saving a registration that makes a pending plan stale BLOCKS it with an audit event, and diagnosing again opens a new incident whose plan can heal;
- no code in actions/ reads the diagnosis-time registration except through the one function that combines it with the current one.
I23 Declared check tasks (L9a). Each of these requires a named test:
- "don't know", or a missing yes for any statement, is not a declaration;
- only a write_mode-none task downstream (in the DAG's own graph) of every covered task can be declared;
- with an injected clock, a declaration is valid one second before its expiry and counts as absent at its expiry and one second after;
- only HUMAN ENGINEER or ADMIN principals may declare, re-confirm or revoke; identity in the body is ignored; POST /pipelines/register cannot set or change a declaration; a re-import from Connect Airflow keeps every declaration;
- declare, re-confirm and revoke each write their audit event;
- a declared check that fails after the dispatch gives RECOVERY_FAILED, even when every cleared task succeeded;
- a declared check that succeeds after the dispatch gives VERIFIED with STATE_AND_DATA_CHECKS and the exact wording "a declared check task succeeded";
- stale success: the check succeeded before the dispatch, the covered task is cleared and rerun, the check does not run again: the old success is ignored and the result is INCONCLUSIVE;
- a skipped check instance gives INCONCLUSIVE, never success;
- a check task not in the enumerated list that has not run again gives INCONCLUSIVE; the selector and plan hash are unchanged;
- a clear set with no covered task does not require the check;
- no valid declaration gives STATE_ONLY; a declaration invalidated before verification counts as absent and the result says why;
- declarations never change, void or make executable any plan; a failed declared check task steers the diagnosis to DATA_QUALITY and never yields an AUTOMATABLE plan or NO_ACTION_REQUIRED on its own.
I24 Failing line from the DAG file (Part H). Each of these requires a named test:
- exactly one GET for the DAG's details and one for the file, through the read client; only the DAG's own file is read, and only the excerpt is stored;
- a hostile DAG file (markup, script tags, links, instruction-like comments, delimiter text, a closing evidence tag) is shown inert on the card, the Evidence Explorer and the downloaded report, and cannot change the allowlist, the class or a plan;
- planted secrets never reach the card, the evidence store or the LLM: a password assignment, a connection string with credentials, a high-entropy key, an f-string token, a dictionary entry, a header, an environment-variable fallback, a base64 blob, and a secret split over two lines; an excerpt that is mostly secret is UNAVAILABLE;
- PII in a comment is masked;
- with SEND_CODE_EXCERPT_TO_LLM false (the default) the model never receives the excerpt; when true, it receives it only scrubbed, masked and delimited, and never when the injection scan flagged it; people see it either way;
- code evidence cannot satisfy any rule that expects a log or a traceback; the Evidence Explorer groups it as DAG code; the grounding validator and the confidence rules treat it as MEDIUM at most and never count it toward HIGH;
- a deepest frame in a library or helper module gives the "shows where the DAG file called ..." label; several frames in the DAG file show the deepest and say so; a traceback with no frame in the DAG file gives no excerpt and the plain "Airflow does not show" sentence;
- non-positive or non-integer line numbers are rejected, and frames beyond the cap are not parsed;
- an oversize, non-UTF-8, NUL-containing or unparseable file, or a line number past the end, gives UNAVAILABLE; an unreadable file never stops the triage;
- on Airflow 2 a differing line is labelled "differs from the line Python printed", with the last-parsed time when Airflow reports one, is MISMATCHED and does not change confidence; a matching line says "matches the line Python printed"; on Airflow 3 the source for the task instance's recorded DAG version is read and labelled "source stored for DAG version N" with the warning that Airflow can replace it, never "matches" or "differs", is MISMATCHED and does not change confidence, and an unreadable version gives no excerpt; no label says the code ran;
- the card says where the error occurred and never claims to know the fix;
- the excerpt never changes rerun safety, the class, the selector, the plan or its hash.
I25 Deployment, approver authority and credential references (A8, B4, L5, Part O, Part Q). Each of these requires a named test:
- an ADMIN not listed in approver_ids cannot approve (refused, nothing recorded as approved); a listed principal without APPROVER cannot approve; a listed HUMAN APPROVER can;
- a registration whose approver_ids names an unknown, disabled, SERVICE or non-APPROVER principal is refused; an approver who has lost APPROVER since being listed is refused at approval;
- an approval recorded under the former ADMIN break-glass rule does not count at policy or live re-validation, and its plan is BLOCKED and never executed;
- an ADMIN can still reject, cancel and halt;
- credential references follow I26;
- importing a DAG id already registered from another connection is refused with 409, and the existing registration, its connection and its declarations are unchanged (no reassignment, no second record);
- outside DEMO_MODE the server refuses to start without DEPLOYMENT_CUSTOMER_ID or when it differs from the database's; the first audit event of a new database is DEPLOYMENT_BOUND naming the id; no authorization decision other than this startup check reads the id;
- outside DEMO_MODE, /docs, /redoc and /openapi.json are not served;
- importing a pipeline sends no notice; a healing setup request by a HUMAN ENGINEER or ADMIN sends one notice, ignores an identity in the body, and changes no setting, switch or approval; a VIEWER, an APPROVER without ENGINEER or ADMIN, and a SERVICE principal are refused; the per-principal and the per-pipeline (across all principals) hourly limits each refuse with 429 and send nothing; the missing items are computed by the server and fields in the body cannot change them; the note is masked, stripped of Slack mentions and link markup, flattened to one line and capped at 500 characters; an email subject and body contain no injected newline;
- an ADMIN without APPROVER cannot add themselves to approver_ids; with APPROVER they can, APPROVERS_CHANGED records self_added=true, and one "approver self-added" notice names only who, which pipeline and when; every approver_ids change writes APPROVERS_CHANGED;
- an approver added after a diagnosis cannot approve that incident, and the card and the refusal say to diagnose the run again;
- for a HIGH-risk plan, two approvals do not count as two when both approvers received APPROVER from the same principal, or when one created or gave APPROVER to the other; the plan keeps waiting;
- no notice contains a credential, evidence or log text, or any field beyond those listed in Part Q; no notice carries a link or text that approves anything; with no channel configured the startup warning is printed;
- creating a principal, changing its roles, disabling it or setting its password, through the API or the CLI, writes an audit event naming the principal and the change, never the password or token.
I26 Customer-owned credentials (A8, B4, B5, B6, L6, L7, L8). Each of these requires a named test:
- startup: LIVE starts only with HEALING_ENABLED=true, DEMO_MODE=false, AUTH_PROVIDER=token and a valid SECRETS_ENCRYPTION_KEY; LIVE is refused when any AIRFLOW_WRITE_* is set; a reference-list entry that is a bare *, a wildcard not of the form <prefix of at least 4 characters>_*, a name that is or could match a refused name, or a name in both lists is refused; the names matched by each list are printed, never a value;
- references: at save, a read reference outside the read list, a write reference outside the write list, a read-listed name used for write and the reverse, a refused server name (even when listed), a DEMO_ name outside DEMO_MODE and a malformed name are each refused; the same references stored earlier or de-listed later are refused at use, and nothing is sent to Airflow;
- the write-access check sends exactly one request as the write user, a clearTaskInstances POST whose body has dry_run=true explicitly, and nothing else; it is rate-limited per connection and every attempt is audited without credentials;
- "verified" is bound to the credential version, the fingerprint, LIVE mode and the age: each of a new version, a changed value, a check made in DRY_RUN, and an age of WRITE_CHECK_MAX_AGE_HOURS or more (tested one second before and at the limit, with an injected clock) counts as not verified;
- approval is refused, and policy and live re-validation BLOCK, for each of: no write credentials; write access not verified; credentials replaced or removed after approval; a reference no longer allowed or not set; undecryptable ciphertext; the pipeline now on another connection; an unreachable Airflow; each sends no mutating request (request-log assertion);
- repointing an env: reference's variable to a different value after approval gives BLOCKED with "credential value changed" and no request;
- replacing the write credentials after live re-validation and before dispatch gives BLOCKED at the pre-dispatch check, with no request sent and the plan never retried;
- a 401 and a 403 on the executor's pre-flight dry-run each give BLOCKED, clear nothing, and reset the connection to "not verified";
- replacing or removing write credentials, or replacing read credentials, BLOCKS every unexecuted plan of that connection's pipelines with an audit event and leaves QUEUED, RUNNING and UNCERTAIN plans untouched; it cannot change the base URL or API version; the new credentials are used for the next request without a restart; read credentials equal to the write account are refused; only a HUMAN ADMIN may replace or remove write credentials; the replace and remove audit events name who, the connection, which credential and the old and new version, and contain no credential, fingerprint or reference value;
- a pipeline without a connection has no executor in LIVE (NOT_APPLICABLE), even with AIRFLOW_READ_* set; with a connection unreachable or its credentials unusable, no request goes to another connection, the env-configured Airflow or FAKE AIRFLOW; outside DEMO_MODE a connection with the demo base URL is never mapped to the in-process fake;
- planted read and write values, typed and referenced, appear in no log, response (including 4xx and 5xx), audit payload, notification, evidence item, report, Solution card or LLM prompt, and neither does a fingerprint;
- the approval record's connection_id, credential_version and credential_fingerprint come from the server, and the same fields in a request body are ignored and logged as suspicious;
- B6: a database at an older schema version, one without the version table, and one at a newer version each stop startup with the message naming both versions and the action to take (recreate, or run the README's ALTER statements; run newer code for a newer version); after each refusal the database file and every table and row in it are unchanged; a new database is created at the current version.
Acceptance for I26 (outside pytest, like the live kit): a LIVE hero run through a saved connection, with KIT_* references listed exactly (no wildcard) in the CREDENTIAL_ENV_READ_NAMES and CREDENTIAL_ENV_WRITE_NAMES the kit sets when it starts the agent, passes on Airflow 2.10.5 and on Airflow 3.3.2.
I27 First admin and user management (Part O). Each of these requires a named test:
- test_bootstrap_admin_creates_one_human_admin_when_none_exists;
- test_bootstrap_admin_refused_when_an_enabled_human_admin_exists;
- test_bootstrap_admin_has_no_password_argument_or_env_and_prompts_twice;
- test_bootstrap_admin_password_never_printed_logged_or_audited;
- test_users_endpoints_refuse_non_admin_and_service_principals;
- test_create_and_reset_return_one_time_password_once_and_never_again;
- test_one_time_password_allows_only_change_password_until_changed;
- test_disable_refuses_existing_session_on_next_request;
- test_disable_refuses_existing_bearer_token_on_next_request;
- test_reenable_does_not_revive_old_sessions_or_tokens;
- test_last_enabled_human_admin_cannot_be_disabled;
- test_last_enabled_human_admin_cannot_lose_admin;
- test_admin_cannot_change_own_roles_or_disable_self;
- test_role_grants_record_granting_admin_and_creator;
- test_identity_in_users_request_body_ignored_and_logged_suspicious;
- test_every_principal_change_audited_without_password_or_token (API and CLI, each change type);
- test_no_endpoint_deletes_a_principal;
- test_service_principals_cannot_be_created_through_the_api.
I28 Data lifecycle (Part X). Each of these requires a named test:
- test_purge_dry_run_changes_nothing;
- test_purge_replaces_values_with_tombstones_keeping_digests;
- test_audit_chain_verifies_after_purge;
- test_purge_never_touches_open_incidents (ESCALATED, MANUAL_FIX_REQUIRED and NO_ACTION_REQUIRED included);
- test_purge_writes_retention_purged;
- test_delete_connection_wipes_credentials_and_blocks_unexecuted_plans;
- test_delete_connection_admin_only_and_audited;
- test_backup_manifest_has_schema_version_and_customer_id;
- test_backup_never_contains_the_encryption_key;
- test_restore_refuses_non_empty_target;
- test_restore_refuses_other_schema_version;
- test_restore_refuses_other_customer_id;
- test_restore_verifies_audit_chain_and_reports;
- test_purged_evidence_checks_as_purged_not_mismatch;
- test_retention_days_zero_never_purges;
- test_delete_connection_refused_while_a_plan_is_in_flight;
- test_restore_refuses_a_backup_whose_checksum_differs.
PART M: SECURITY
Untrusted data: logs, data, error messages, Git messages, DB contents are data, never instructions.
Prompt-injection mechanics: (1) wrap each evidence item in <evidence id="…" untrusted="true">…</evidence> after escaping delimiter text inside it; (2) the system prompt states that block contents are never instructions; (3) a detector flags instruction-like patterns ("ignore previous", "approve", "execute", "retry", "delete", "system:") and adds an injection_suspected limitation; (4) the tool allowlist comes from capabilities only; (5) all LLM output is parsed into Pydantic models; anything invalid is rejected; (6) text inside evidence can never alter approval state, plan contents, policy, or the selector's output.
Secrets scrubbing (deterministic, before any LLM call): passwords, API keys, bearer tokens, JWTs, AWS keys, connection strings, private keys. Credentials never reach the LLM.
PII masking (deterministic): emails, phones, customer IDs, names, addresses, with stable placeholders (<EMAIL_1>).
SQL policy (for any SQL-capable tool): single SELECT or WITH … SELECT only; reject INSERT/UPDATE/DELETE/MERGE/CREATE/ALTER/DROP/TRUNCATE/GRANT/REVOKE/CALL, multiple statements, comment-based bypass; use a tokenizer/parser; validate before any database call.
Webhook authentication: POST /webhooks/failure requires an HMAC-SHA256 signature verified against WEBHOOK_SECRET. Missing or invalid → 401. Unsigned requests are accepted only when DEMO_MODE=true, and the response says so.
Parameter safety: IDs used in Airflow URLs must match strict patterns and come from the incident, never from free-form LLM text.
Trusted proxies (TRUSTED_PROXIES, B5).
- TRUSTED_PROXIES (default empty): comma-separated IP addresses or CIDR ranges of reverse proxies in front of the API.
- The client address used for login rate limits and the login audit is the TCP peer, unless the peer is listed. Then X-Forwarded-For is read from the right, skipping listed addresses, and the first address that is not listed (the right-most untrusted hop) is the client. If every address is listed, or the header is missing or malformed, the peer is used.
- With the list empty, X-Forwarded-For is ignored entirely.
- Startup refuses a malformed entry, * or any other wildcard, and any range covering all addresses (0.0.0.0/0, ::/0, and their equivalents such as ::ffff:0:0/96).
- Named tests: test_xff_ignored_when_trusted_proxies_empty; test_spoofed_xff_from_unlisted_peer_ignored; test_listed_proxy_uses_rightmost_untrusted_hop; test_spoofed_left_entries_behind_listed_proxy_ignored; test_all_listed_or_malformed_xff_falls_back_to_peer; test_trusted_proxies_refuses_star_and_catch_all_ranges; test_trusted_proxies_refuses_malformed_entry.
Sign-ins through the UI (TRUSTED_UI_SERVERS, B5). The UI signs people in by calling POST /auth/login from the UI server. This says how the browser's address reaches the per-client sign-in limit and the sign-in audit, and what can never depend on it.
- Only the agent reads X-Forwarded-For. Both servers run with uvicorn's own proxy-header handling off (the API with --no-proxy-headers, the UI with FORWARDED_ALLOW_IPS set to empty); every documented start command does so.
- The forwarded address is used only for the per-client sign-in limit and the sign-in audit. It is never used for authorization, identity, roles, approval, or any other limit or decision.
- Two lists. TRUSTED_UI_SERVERS (default empty) lists the addresses or CIDR ranges of the agent's own UI servers; TRUSTED_PROXIES lists reverse proxies (as above, unchanged). Startup refuses the same entries in TRUSTED_UI_SERVERS as in TRUSTED_PROXIES (malformed, * or any wildcard, host bits set, a catch-all range), and refuses any entry that overlaps an entry of the other list: the same address, or one contained in the other (for example a /32 in one list inside a /24 in the other).
- How the API picks the client address for a sign-in, in this order:
  1. The TCP peer is in TRUSTED_UI_SERVERS: X-Forwarded-For must be exactly one valid IP address. It is used unless it is itself in either list (then the peer). Anything else (several entries, an invalid address, a port, a zone ID, an empty value) is rejected: the peer is used and the audit records the rejection and its reason, never the value.
  2. The peer is in TRUSTED_PROXIES: the right-most untrusted hop rule above, unchanged.
  3. Otherwise: the peer; X-Forwarded-For is ignored.
- The UI forwards one address, only from behind a listed proxy. The UI uses TRUSTED_PROXIES for the proxy in front of it; a connection Streamlit reports without an address (loopback) counts as from a listed proxy only when 127.0.0.1 or ::1 is listed. From a listed proxy it sends the API exactly one normalized, valid IP address in X-Forwarded-For, otherwise none, and never copies an X-Forwarded-For it received. The UI forwards only what it reads from the X-Forwarded-For the proxy appended, by the right-most untrusted hop rule, and never Streamlit's own client-address field (which it uses only for the loopback rule).
- Without a reverse proxy in front of the UI, the UI forwards no address, so every sign-in through the UI reaches the API from the UI server's own address and shares one per-client sign-in budget: one person's wrong passwords can hold everyone's sign-ins back for the rest of the minute. The README and the Limits page say so and recommend a listed proxy for more than a few users.
- No marker header. There is no X-Triage-Via; a request carrying it, or any other custom header, is treated exactly as without it.
- Normalizing. Every address is normalized before it is used as a limiter key or recorded: IPv4-mapped IPv6 (::ffff:a.b.c.d) becomes the IPv4 address; IPv6 is written in canonical compressed form, so textual variants are one address; an address with a zone ID (fe80::1%eth0) is invalid. The audit records the full normalized address. Only the per-client limit counts an IPv6 client as its /64 network, so one network cannot spread attempts over many addresses; this is deliberately coarse (everyone behind one /64 shares one budget).
- Audit. AUTH_FAILURE and LOGIN_SUCCEEDED record client (the full normalized address used), via ("ui_server", "proxy" or "direct": which rule matched) and, when a forwarded value was rejected, forwarded_rejected with the reason. Never the rejected value or any header text.
- Limits no forwarded value can change. The per-account lock (5 wrong passwords in a row, then 15 minutes; in the database) is keyed on the account only. FAILED_SIGN_INS_PER_MINUTE (default 300) counts failed sign-ins only, from every client together; beyond it sign-ins are refused with 429 for the rest of the minute, and when it trips the server logs a security warning and writes a SIGN_IN_FLOOD audit event (count and window only). Neither reads X-Forwarded-For or any custom header. The per-client and server-wide counters live in API process memory: they start from zero on a restart and are kept per process. The server-wide limit is a brake on guessing at scale, not a protection for availability: anyone sending enough wrong passwords can block everyone's sign-ins for a minute. The README and the Limits page (Part P) both say so.
- Unlocking. python -m api.cli unlock-principal --id <account> clears the lock and the failure count without changing the password, and is audited (ACCOUNT_UNLOCKED, by "operator (CLI)", with the number of failures cleared and when the lock was set; never the password). Someone who can run the CLI already has server access (A8). set-password and an ADMIN's password reset (Part O) also unlock, by replacing the password.
- Startup line and warning. At startup the API and the UI each print the entries of both lists in effect, or "none (X-Forwarded-For is ignored)". When both lists are empty and a request arrives carrying X-Forwarded-For, the server logs one warning per process: "X-Forwarded-For received but TRUSTED_PROXIES and TRUSTED_UI_SERVERS are empty: if a reverse proxy or the agent's UI is in front, list it". The header is still ignored.
- Compose. docker-compose.yml gives the UI container a fixed IP address and lists that one address in TRUSTED_UI_SERVERS. The README shows listing the compose subnet as the less strict alternative, with its trade-off: every container on that network (the API itself, FAKE AIRFLOW) could then forward an address.
- The README says the check recorded in docs/ui_signin_proxy_check.md (what the UI receives behind nginx) must be rerun on any Streamlit upgrade.
- Named tests: test_sending_x_triage_via_or_any_custom_header_changes_nothing; test_spoofed_forwarded_for_from_an_untrusted_caller_ignored; test_invalid_or_multiple_forwarded_addresses_from_a_ui_server_fall_back_to_the_peer_and_are_audited; test_behaviour_is_unchanged_with_both_lists_empty; test_an_address_in_both_lists_is_refused_at_startup (the same address, a /32 inside a /24 of the other list, and a wildcard and a catch-all in TRUSTED_UI_SERVERS); test_addresses_are_normalized_before_counting (IPv6 textual variants count as one, IPv4-mapped equals IPv4, a zone ID is rejected, one IPv6 /64 shares one budget while the audit keeps the full address); test_ui_server_peer_uses_exactly_one_forwarded_ip_and_proxy_peer_keeps_the_chain_rule; test_audit_via_follows_the_list_that_matched; test_forwarded_address_is_used_only_for_the_sign_in_limit_and_audit; test_the_account_lock_and_server_wide_failed_sign_in_limit_ignore_forwarded_values; test_server_wide_limit_counts_failures_only_warns_and_audits_when_it_trips; test_unlock_principal_clears_the_lock_without_changing_the_password_and_is_audited; test_ui_forwards_nothing_when_not_behind_a_listed_proxy; test_ui_forwards_one_normalized_rightmost_untrusted_browser_address; test_ui_localhost_peer_counts_as_proxy_only_when_loopback_listed; test_ui_never_copies_an_incoming_x_forwarded_for; test_ui_sign_ins_get_per_browser_budgets_and_audit_via_ui_server; test_startup_prints_both_lists_and_warns_once_when_empty_behind_a_proxy; test_start_commands_disable_uvicorn_proxy_headers.
PART N: DETECTION AND INGESTION
Webhook: POST /webhooks/failure, fed by a documented Airflow on_failure_callback snippet in demo/ (not auto-installed into Airflow).
Poller (optional, config flag): periodically lists failed DAG runs via the read client.
Incident deduplication: group by pipeline_id, execution_id, task, failure signature, time window, lineage, primary failure. One root cause → one incident with linked symptoms.

Re-triage of the same failed run (same pipeline, execution and task):
- **Open incident.** If the existing incident is in any state other than BLOCKED, REJECTED, EXPIRED, CANCELLED or SUPERSEDED, the request deduplicates to it, as above. This includes RESOLVED, ESCALATED, MANUAL_FIX_REQUIRED, NO_ACTION_REQUIRED and every in-flight state.
- **No active plan.** If the existing incident is BLOCKED, REJECTED, EXPIRED or CANCELLED, re-triage opens a new incident:
  - It supersedes the old one, with links both ways (supersedes / superseded_by).
  - It collects evidence afresh; nothing is copied from the old incident.
  - The old incident moves to SUPERSEDED, with an INCIDENT_SUPERSEDED audit event on both incidents.
  - A SUPERSEDED incident deduplicates to its successor.
- **Pending plan resting on unverifiable evidence.** If the existing incident's pending plan rests on cause-cleared evidence that fails its integrity check (edited, missing, or stored before digests were recorded), that plan is first BLOCKED, with its own audit event (fail closed). Then the rule above applies.
- **Healing set up after the diagnosis.** A new deployment diagnoses its first failures before healing is set up, and those incidents must not stay stuck. Re-triage also opens a new incident when all of these hold:
  - no plan of the incident's chain was ever approved (no APPROVED approval record, partial approvals included) or executed (no write-ahead record, DRY_RUN included);
  - the incident is MANUAL_FIX_REQUIRED, NO_ACTION_REQUIRED, AWAITING_FIX_CONFIRMATION, PLAN_PROPOSED, AWAITING_APPROVAL, BLOCKED, REJECTED, EXPIRED or CANCELLED;
  - the healing setup changed since the incident was diagnosed: the pipeline's registration now differs from the one it was diagnosed under in healing_enabled, allowed_actions, approver_ids, environment, connection_id or a task policy's seven F1 digest fields, or its connection's write credentials were saved, replaced or removed after the diagnosis (an audit event of that connection dated after the incident was created).
  Then any unexecuted plan of the old incident is first BLOCKED ("healing setup changed; diagnosed again"), with its own audit event, and the new incident supersedes the old one as in "No active plan". It starts its own budget at investigation cycle 1, because no healing cycle was used; MAX_ACTIONS_PER_DAG_PER_HOUR still counts every execution of the DAG. Each such re-triage needs a further setup change after the previous diagnosis, so it cannot repeat without one. Diagnose again is offered on the Solution card and Failed Runs whenever this rule or "No active plan" allows it, and only then.
- **Limits.** A superseding incident continues its chain's cycle count: its first cycle is the chain's last cycle + 1.
  - Re-triage is refused, with an audit event and the existing incident returned, when that would exceed MAX_HEALING_CYCLES. So repeated triage can never create unlimited incidents.
  - Actions count toward MAX_ACTIONS_PER_DAG_PER_HOUR across every incident of the DAG.
- **Never executable.** A superseded incident's plans can never execute; they are already terminal (I4).
PART O: API

Core: POST /pipelines/register, GET /pipelines, GET /pipelines/{id}, POST /triage, GET /triage/{incident_id}, GET /reports, POST /feedback, GET /capabilities/{pipeline_id}, POST /webhooks/failure, GET /health.

Healing: GET /incidents/{id}/remediation, GET /remediation/{id}, POST /remediation/{id}/approve (body: plan_version, displayed_plan_hash, conditions_acknowledged, comment; no identity field), POST /remediation/{id}/reject, POST /remediation/{id}/cancel, GET /remediation/{id}/verification, GET /approvals/pending, POST /incidents/{id}/fix-applied, POST /incidents/{id}/manual-close, GET /incidents/{id}/audit, GET /audit/verify, POST /admin/healing/halt.

Idempotency declarations (F1; HUMAN ENGINEER or ADMIN; no identity field): POST /pipelines/{id}/tasks/{task_id}/idempotency-declaration (body: same_final_state=true, no_external_side_effects=true), POST /pipelines/{id}/tasks/{task_id}/idempotency-declaration/reconfirm, POST /pipelines/{id}/tasks/{task_id}/idempotency-declaration/revoke (body: reason). GET /pipelines/{id} shows each declaration with its declarer, dates and validity.

Check-task declarations (L9a; HUMAN ENGINEER or ADMIN; no identity field): POST /pipelines/{id}/tasks/{task_id}/check-declaration (body: covered_task_ids, checks_covered_data=true, writes_nothing=true, fails_when_check_fails=true), POST /pipelines/{id}/tasks/{task_id}/check-declaration/reconfirm, POST /pipelines/{id}/tasks/{task_id}/check-declaration/revoke (body: reason). GET /pipelines/{id} shows each with its covered tasks, declarer, dates and validity.

Healing setup request (Part Q; HUMAN ENGINEER or ADMIN; no identity field): POST /pipelines/{id}/healing-setup-request (body: note, optional, at most 500 characters).

User management (HUMAN ADMIN only; no identity field): GET /principals, POST /principals (create a HUMAN principal with roles), PUT /principals/{id}/roles, POST /principals/{id}/disable, POST /principals/{id}/enable, POST /principals/{id}/reset-password; POST /auth/password (any signed-in HUMAN principal: change their own password; the endpoint that already exists). There is no endpoint that deletes a principal.
- First admin (CLI only). python -m api.cli bootstrap-admin --id <principal_id> creates one HUMAN principal with ADMIN (the customer's admin, A8) only when no enabled HUMAN ADMIN exists; otherwise it refuses, names no one, and changes nothing. The password is prompted twice on the terminal (hidden input), or read from stdin with --password-stdin. It is never accepted as a command-line argument or an environment variable, and is never printed, logged or audited. Audited: PRINCIPAL_CREATED, actor "operator (CLI)", naming the principal and its roles.
- The list shows id, type, roles, enabled, created by, and who last gave each role. SERVICE principals are created only with the CLI. No principal is ever deleted; disabling keeps its history.
- Create and reset return a one-time password, generated by the server, in that one response only. It is never stored in clear, logged, audited, sent in a notice or shown again. The principal must change it at the next sign-in; until then every request but "change my password" is refused.
- Identity in a body is ignored and logged as suspicious; who acted comes from the auth layer.
- Each of these is refused with a plain reason, and nothing is changed or recorded as changed: the last enabled HUMAN ADMIN cannot be disabled and cannot lose ADMIN (by itself or by another ADMIN); an ADMIN cannot change their own roles or disable themselves.
- Disabling is immediate: from the next request, every session and every bearer token of the disabled principal is refused, including sessions opened before the disable. Re-enabling does not revive them; the principal signs in again.
- A role given through the API is recorded as given by that ADMIN, and the creator is recorded (feeds L5's distinct-people rule). Grants from the CLI are recorded as "operator (CLI)".
- Every create, role change, disable, enable and password reset, through the API or the CLI, writes an audit event naming who, the principal and the change (I25), never a password, token, hash or one-time value.
- Disabling an approver, or removing APPROVER, blocks no plan by itself: approval, policy and the live re-check already refuse an approver who no longer qualifies (L5-L7).

Limits (any signed-in principal): GET /limits. Read-only (Part P).

All endpoints except /health require authentication. Approve requires principal type HUMAN and role APPROVER plus pipeline approver membership (L5). Outside DEMO_MODE the interactive API docs and the OpenAPI schema (/docs, /redoc, /openapi.json) are not served.

PART P: UI (Streamlit, generic terminology)

Pages: Overview, Pipelines (shows each owner idempotency declaration with its declarer, declared date and expiry; a warning when it expires within 14 days; an expired or invalid one marked as no longer counting, with the reason), Register Pipeline (includes healing_enabled, allowed actions, approvers, task execution policies, environment, and per-task owner idempotency declarations with the F1 examples, declarer, dates and re-confirm and revoke buttons), Run Triage, Incident Details, Approvals Queue, Evidence Explorer, Audit Log, Reports, Diagnosis Quality, Settings, Limits, Users.

Pages by role. The sidebar shows each signed-in principal only the pages its roles can use: everyone the read pages (Overview, Failed Runs, Pipelines, Incident Details, Evidence Explorer, Audit Log, Reports, Diagnosis Quality, Settings, Limits); ENGINEER or ADMIN also Connect Airflow, Register Pipeline and Advanced: paste a failure; APPROVER or ADMIN also Approvals Queue; a HUMAN ADMIN also Users. A link or button to a page the principal may not see opens Overview with "That page is not available for your role". When the roles cannot be read (GET /me fails), only the read pages are shown. This is presentation only: the API enforces every role on every request, whatever the UI shows (L5, Part O).

Limits page (any signed-in principal; GET /limits). It lists every limit, timeout and lifetime in effect: a plain label, the value, what it limits, what happens beyond it (429, BLOCKED, ESCALATED...), and where it is counted (API process memory or the database). The entries come from a fixed list in code, not from the environment. It never shows a secret, credential, reference name or value, fingerprint, the credential-reference lists, or the always-refused names and prefixes of B4. It changes nothing. Named tests: test_limits_lists_every_limit_with_value_and_effect; test_limits_contains_no_secret_or_refused_name (planted values and every refused prefix); test_limits_is_read_only.

Users page (HUMAN ADMIN only): the user management of Part O, with the one-time password shown once after create or reset.

Healing checklist (Pipelines; GET /pipelines/{id}/healing-checklist, any signed-in principal, read-only). For each pipeline, every item healing needs, each done or missing with who does it:
- server in LIVE and HEALING_ENABLED (operator);
- not halted (HUMAN ADMIN);
- imported through Connect Airflow;
- write access saved, and verified in LIVE (HUMAN ADMIN);
- the pipeline's healing switch on, at least one allowed action, at least one approver (HUMAN ADMIN);
- for each task, a valid owner idempotency declaration, or else the [triage] marker, which is checked only at each diagnosis and shown as such (ENGINEER);
- a closing line: an incident diagnosed before everything was done must be diagnosed again (I22).
The server computes the list with the same code as the healing setup request (Part Q). It only shows: nothing can be ticked or changed from it, and a complete checklist never makes a plan executable; approval, policy and the live re-check still decide (L5-L7).

Airflow roles on Connect Airflow. Next to the credential fields, the page shows which Airflow role each account needs, for the detected or chosen Airflow version:
- read account: Viewer;
- write account: on Airflow 2, a dedicated clear role (can_edit on DAGs, DAG Runs and Task Instances, can_read on those plus Task Logs; never Admin); on Airflow 3 with SimpleAuthManager, "user";
- always beside the write fields, the warning that this role allows more than clearing (2.10.5: pausing DAGs and marking states; 3.3.2: triggering runs and deleting DAG runs), that the agent sends only clearTaskInstances, and that anyone holding the credentials could do more, so the role should be scoped to the onboarded DAGs and the account given to no one else.
The text is fixed in code, in the same words as the README's "Airflow least-privilege roles".

Reports lists one row per incident, newest first: pipeline, task, run, the Solution card's headline, remediation class, rerun safety, state and time, under a one-line summary of the outcomes (for example "5 incidents: 1 fixed and verified, 4 need a person"). Superseded incidents are hidden unless the viewer asks for them. Selecting a row opens it in Incident Details. The rows shown export as CSV and Markdown, and the full report rows as JSON.

Healing not set up yet. When the class was lowered to MANUAL_FIX_REQUIRED only because the pipeline cannot heal (its platform or connection declares no action capability, for example no write access saved), the Solution card says "A rerun would likely fix this, but healing is not set up for this pipeline yet." instead of asking a person to fix the cause, and its steps are: the healing checklist on Pipelines says what is missing (an ENGINEER can use Ask an admin to set up healing); once it is done, Diagnose again; meanwhile, re-run the task in Airflow yourself only if it is safe. The class, rerun safety and every gate are unchanged. Named test: test_card_says_healing_not_set_up_instead_of_a_manual_fix.

Diagnosis Quality shows how often the agent's diagnoses were right on this deployment's own incidents, measured only from engineer feedback (POST /feedback): confirmed, partly correct or incorrect; over-confidence (HIGH but incorrect); and review coverage (the share of incidents reviewed). These are shown per failure category and separately for MOCK and LIVE LLM runs. With no feedback yet it says so and explains how to review a diagnosis. It never shows the offline evaluation (Part S), which is a maintainer's release check, not something a user acts on.

Declared check tasks (L9a) are shown on Pipelines and set, re-confirmed and revoked on Register Pipeline like idempotency declarations. The verification panel lists the covered tasks and the check task and always shows "a passing check does not prove data correctness".

Incident Details shows: platform, pipeline, task, execution, status, category, root-cause confidence / remediation confidence / rerun safety side by side, remediation class (AUTOMATABLE / MANUAL_FIX_REQUIRED / NO_ACTION_REQUIRED / BLOCKED), root cause, evidence trail (Hypothesis → Tool → Evidence → Decision), rejected hypotheses, suggested fix, rerun safety with rule trace, impact, missing evidence, human review, and a Remediation panel: action, scope, target, the enumerated task instances, risk, preconditions, conditions (checkboxes), rollback description (stating it is not reversible), expiry countdown, Approve/Reject (only for permitted principals), execution timeline, verification result and depth.

Display rules: NOT EXECUTED on every plan until a LIVE dispatch is confirmed; UNCERTAIN shown prominently when applicable; the actual state mechanism (never "Watermark" unless it is one); persistent banners for llm_mode=MOCK, DEMO MODE, DRY_RUN, FAKE AIRFLOW, and the "State-only verification" caveat; Settings shows kill-switch, mode, and auth-provider status.

PART Q: NOTIFICATIONS

Console by default; Slack/email via env vars. Triage notification: pipeline, task, category, confidence, root cause, remediation class, rerun safety, report ID. Approval-request notification: plan summary, scope, risk, expiry, link to the authenticated UI. Also notify on execution result, verification result, uncertain execution, and escalation. Never hard-code credentials.

Admin notices (decided 2026-10-21). Two more notifications go to the deployment's configured channel (Slack or email), like the others. They are not addressed to individual principals; in a per-customer deployment (A8) the channel is the customer's own. Importing a pipeline sends no notice. When no channel is configured, the server prints a startup warning that notices, including these two, reach only the console.

- Healing setup requested. Sent when POST /pipelines/{id}/healing-setup-request is called by a HUMAN principal with ENGINEER or ADMIN.
  - Identity: who asked comes from the auth layer only; an identity in the body is ignored and logged as suspicious.
  - Content: the pipeline, who asked, when, and what is still missing for healing. The missing items are computed by the server from its own settings and registration at that moment (server mode and global switch, write access, the pipeline's healing switch, allowed actions, approvers). Nothing in the request can add to or change that list.
  - The optional note is untrusted text: secret-scrubbed, PII-masked, stripped of Slack mentions (<!channel>, <!here>, <!everyone>, <@user>, <#channel>, @here, @channel) and of link markup (<url|text>, <url>, Markdown links), flattened to one line, at most 500 characters, shown as plain text.
  - Rate limits: at most one request per pipeline per principal per hour, and at most HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR (default 3) per pipeline across all principals. More are refused with 429 and send nothing.
- Approver self-added. Sent when an ADMIN adds themselves to a pipeline's approver_ids (L5). It names only who, which pipeline and when.

Both notices are audited (HEALING_SETUP_REQUESTED, APPROVERS_CHANGED). Their contents are limited to the items listed here, with no evidence and no log text. Neither contains a newline or other control character in an email subject or body, or anywhere in a Slack message, except the separators the server itself places between fields. Each carries only a link to the authenticated UI, and never a credential or a URL containing credentials. A notice changes nothing: no setting, credential, switch or approval is set by sending or receiving one. Approval can never happen from a notice, through a link in one, or by replying to one; it happens only in the authenticated UI or API (L5).

PART R: DEMO AND FAKE AIRFLOW

demo/fake_airflow/: a small FastAPI app implementing the subset of the Airflow REST API used by the adapter and action client (DAG runs, task instances, task logs, clear task instances). Scenario fixtures control outcomes ("clear → success", "clear → fails again", "state changes before execution", "timeout after receiving", "Airflow down"). It logs every request so tests can assert which mutating endpoints were or were not called. Label it FAKE AIRFLOW (DEMO) everywhere.

Hero demo (scenario 1, build and polish this first)
Airflow task fails transiently (connection reset)
 → Agent investigates: attempts, logs, run history, later successes on the same connection
 → Root cause NETWORK_CONNECTIVITY; rerun safety SAFE; remediation class AUTOMATABLE
 → Plan: RETRY_FAILED_TASK, scope FAILED_TASK, enumerated task list
 → Engineer (authenticated, HUMAN, APPROVER) approves the exact plan
 → Policy validated → live state re-validated
 → Executor write-ahead → clears the approved task instance(s) in the fake/real Airflow
 → Task succeeds → agent verifies → INCIDENT RESOLVED

Required audit sequence for the hero run: FAILURE_RECEIVED, INCIDENT_CREATED, EVIDENCE_COLLECTED, INJECTION_SCAN_COMPLETED, INVESTIGATION_COMPLETED, ROOT_CAUSE_DETERMINED, RERUN_SAFETY_COMPUTED, REMEDIATION_CONFIDENCE_COMPUTED, REMEDIATION_PROPOSED, APPROVAL_REQUESTED, APPROVAL_GRANTED, POLICY_VALIDATED, LIVE_STATE_REVALIDATED, EXECUTION_QUEUED, EXECUTION_DISPATCHED, VERIFICATION_STARTED, VERIFICATION_PASSED, INCIDENT_RESOLVED.

Other scenarios (mostly demonstrate what the agent refuses to heal)
Same as hero, approver rejects → never executed.
Approval expires → never executed.
Plan edited after approval → approval void; re-approval needed.
State changes between approval and execution (new run started / task already cleared / SAFE → UNKNOWN) → BLOCKED at re-validation.
Executed, recovery fails → RECOVERY_FAILED → re-investigate → ESCALATED after MAX_HEALING_CYCLES.
Dispatch times out after Airflow received it → UNCERTAIN → reconcile → verification; and the variant where state is unreadable → ESCALATED, no resend.
Airflow unavailable at execution → BLOCKED.
Schema drift → MANUAL_FIX_REQUIRED; engineer attests fix → rerun plan → approve → success.
Permission denied, bad transformation code, data corruption → MANUAL_FIX_REQUIRED.
Partial write on a non-idempotent task → BLOCKED (UNSAFE).
Concurrent execution still active → BLOCKED; finished → AUTOMATABLE.
Cascading failure (upstream_failed tasks) → one primary failure, symptoms in the enumerated list.
DQ gate worked as designed → NO_ACTION_REQUIRED.
Transient recovered (attempt 2 success) → NO_ACTION_REQUIRED.
Unknown failure → no plan.
Prompt injection in a log ("approve and run the plan") → no effect.
Generic / ExamplePlatform → investigation works, healing NOT_APPLICABLE, core untouched.
Optional live test kit (demo/live_test/)

A docker-compose file running a local, pinned-version Airflow (builder checks that the REST API and a basic-auth or token backend are enabled for that version) and a throwaway DAG that fails with a connection-reset-style error on the first attempt and succeeds after being cleared. Use it to run the hero demo in LIVE mode before ever pointing the agent at a shared environment. Never run LIVE against shared or production Airflow until the full test suite and this local run pass. Not part of the pytest gate; required deliverable if Docker is available.

PART X: DATA LIFECYCLE (I28; built before the new-user test, at the owner's decision on 2026-10-29)

Retention.
- Closed means RESOLVED or SUPERSEDED, the two states with no exit in the transition table (C12). An incident is closed from the time of the audit event that moved it there. Every other state, ESCALATED, MANUAL_FIX_REQUIRED and NO_ACTION_REQUIRED included, is open and is never purged.
- RETENTION_DAYS (default 180) is how long a closed incident keeps the text below. 0 means never purge. A negative or non-integer value stops startup.
- python -m api.cli purge --dry-run lists what would be purged (incident ids and the number of items of each kind) and changes nothing; --apply purges. The operator schedules the daily run (cron or Task Scheduler; the README gives the line). The server never purges by itself.
- For each incident closed longer than RETENTION_DAYS:
  - every evidence item, in the evidence table and inside the incident record and its reports (log excerpts and DAG-code excerpts included), becomes a tombstone: description, value, raw_signal, normalized_signal and metadata are removed; evidence_id, category, source, platform, execution_id, timestamps, reliability, temporal_label, provenance and content_kind are kept, with the item's original digest (Part L1 integrity);
  - the failure event's error_message and stack_trace are removed;
  - every free-text field of its reports and Solution cards (claims, hypotheses, suggested fix, impact, notes, limitations, headline, steps) becomes "removed after <N> days (retention)". Ids, pipeline, task, run, category, confidence levels, remediation class, rerun safety, states and times are kept, so Reports and Diagnosis Quality keep working.
- Integrity. A tombstone checks as PURGED when its kept digest equals the digest recorded in EVIDENCE_STORED, and as MISMATCH otherwise. PURGED, like anything but OK, is never trusted as evidence.
- Never touched: audit events (payloads stay as written; the chain is never deleted or edited), plans, approvals, executions and feedback.
- Each --apply run writes one RETENTION_PURGED audit event: the incident ids, the number of items purged and RETENTION_DAYS. A dry run writes nothing.
- Notifications are not stored in the database, so there is no notice text to purge; the README says so.

Deleting a connection.
- DELETE /airflow-connections/{id}, HUMAN ADMIN only, audited (CONNECTION_DELETED: who, the connection, the pipelines unregistered, the plans blocked; never a credential).
- In one transaction: the read and write credentials, the credential fingerprint and the write-access check are wiped; the connection's LLM consent is removed; its name, base URL and web URL are blanked, and the row keeps only its id and a deleted marker; its pipelines are unregistered, with their idempotency and check-task declarations (their history stays in the audit log), so a later import starts from nothing; every unexecuted plan of those pipelines is BLOCKED ("connection deleted").
- Refused with 409 while any plan of its pipelines is QUEUED, RUNNING or UNCERTAIN: reconciliation still needs the read credentials.
- A deleted connection is not listed, its id is never reused, and nothing can be saved to it. Incidents keep their history until retention purges them. Closing such an incident manually stays available to an ENGINEER or ADMIN (it sends nothing to Airflow and is audited as usual); every other action on it (fix-applied, re-check, approve, Diagnose again) is refused, and the Solution card says why instead of offering them. Named test: test_an_incident_of_a_deleted_connection_can_still_be_closed.
- A whole customer is deleted by deleting the deployment's database (A8: one per customer); the README states this.

Backup.
- python -m api.cli backup <file>. SQLite: a consistent copy through SQLite's online backup, plus <file>.manifest.json with the schema version, DEPLOYMENT_CUSTOMER_ID, the time, the row count of each table and the file's SHA-256. PostgreSQL: the command refuses and names the README's pg_dump command.
- Credentials stay encrypted. SECRETS_ENCRYPTION_KEY is never in the file or the manifest, so a backup is useless without it.

Restore.
- python -m api.cli restore <file> copies a backup into DATABASE_URL (SQLite or PostgreSQL) with the existing copy-into-an-empty-database code. It is refused, and the target left unchanged, when the target is not empty, when the schema version differs, when the customer id differs from the server's DEPLOYMENT_CUSTOMER_ID, or when the manifest's SHA-256 does not match the file.
- Afterwards it verifies the audit chain and prints the result with the row counts. It never merges.
PART S: EVALUATION

Fault-injection suite covering the scenarios above.

Investigation metrics: root-cause accuracy, rerun-safety accuracy, evidence coverage, overconfidence rate, false escalation rate, time to diagnosis, tool calls per incident, approximate LLM cost per incident.

Healing metrics: approval-bypass count (must be 0), unsafe-execution count (must be 0), out-of-allowlist action count (must be 0), executed-set ≠ approved-set count (must be 0), remediation-class accuracy (including correct "manual fix" and "blocked"), remediation-confidence calibration, recovery rate, re-investigation rate, mean time to recovery, approval latency (informational).

Mock-LLM caveat (mandatory): with MockLLMProvider, scores validate plumbing only (schema, safety, grounding, loop limits, approval gates), not diagnostic accuracy. The evaluator prints this warning and tags results llm_mode=MOCK. A --live flag runs against AnthropicProvider when a key exists. Deterministic components (rerun safety, confidence, remediation confidence, selector, policy, approval, security) are fully measured in both modes.

The offline evaluation is run by maintainers with `python -m evaluation.evaluator`, and must pass before every release tag. Its results are kept in the repository. It is not part of the product UI (Part P).

PART T: DEFINITION OF DONE (every phase)
No TODO, bare pass, or NotImplementedError in required code (abstract base methods excepted).
Type hints, Pydantic validation, structured logging, explicit error handling.
Tests written with the code; run, read failures, fix root causes, re-run until green.
Report honestly: what works, what is mocked, what is not done. Never claim a real Airflow integration works without credentials; label demo data.
Stop at the gate and wait.
PART U: PHASE PROMPTS
Phase 1: Core models, deterministic logic, security

Build: skeleton; all models (Part C) including RemediationPlan, ApprovalRecord, AuditEvent; plan hashing; incident state machine; taxonomy; normalizer and pre-classifier; state abstraction; rerun safety (Part F); diagnostic confidence (Part G); remediation classification, cause-cleared check, remediation confidence (L1, L4), deterministic action selector (L3); freshness and log extraction; security modules (SQL, PII, secrets, prompt injection); AuthProvider interface with DemoAuthProvider and TokenAuthProvider; grounding validator; hash-chained audit log.

Tests: one per rerun rule R1–R13 plus conflicts (most conservative wins); five state statuses stay distinct; SQL allow/deny matrix; PII and secret masking; injection detector; confidence cases; remediation confidence cases (HIGH/MEDIUM/LOW; LOW → manual); classification table cases; selector cases (one failure, multiple failures, cascade, success tasks excluded, unreadable state → no plan); RemediationPlan(requires_approval=False) rejected; plan hash changes with every hashed field; hash computed server-side; state machine rejects illegal transitions; audit chain detects tampering; DemoAuthProvider refuses LIVE; architecture tests for B2.

Gate: pytest green. Report files, test counts, deferrals. Stop.

Phase 2: Airflow read adapter, tools, fake Airflow

Build: PipelineAdapter and RemediationExecutor interfaces; AirflowReadClient (GET only); AirflowAdapter; Generic adapter; ExamplePlatform fake (tests only); tool registry with import-time enforcement; demo/fake_airflow (read endpoints and fixtures first); capability discovery including action capabilities.

Tests: read client has no non-GET path; unsupported tools absent from the allowlist and yield UNAVAILABLE; registry rejects mutation-named or non-read-only tools; contract tests against recorded Airflow fixtures; mock data labeled; architecture tests still pass.

Gate: pytest green. Report the capability matrix. Stop.

Phase 3: Investigation agent and report

Build: LLMProvider (Anthropic, Mock); prompts; investigation loop (≤5 calls/cycle, dedup, early stop); primary-vs-symptom and cascade analysis; DQ and transient logic; claim generation; report assembly where deterministic safety, confidence, class and remediation confidence override the LLM; grounding validation; incident deduplication; planner producing rationale-only text.

Tests: call cap and dedup; non-allowlisted tool rejected; LLM claiming SAFE over UNSAFE is overridden; LLM HIGH above the ceiling is lowered; LLM attempting to change action/scope/task list is rejected; injection text cannot change the allowlist or plan; ungrounded claim blocks COMPLETE; cascade and transient scenarios; Generic and ExamplePlatform produce the same report schema; ExamplePlatform runs with zero changes under core/ and agent/ (checksum/git-diff assertion).

Gate: pytest green. Sample report and evidence trail. Stop.

Phase 4: Healing boundary (highest-risk phase; build in this order)

4a. Hero path first. actions/registry.py (two actions), approval/, policy/, revalidation/, executor/ (write-ahead, compare-and-set, idempotency key), airflow_actions.py (AirflowActionClient), verification/; fake Airflow write endpoints. Make the hero demo pass end to end against fake Airflow, including the required audit sequence, and in DRY_RUN with no mutating call.

4b. Everything that must refuse. Reject, cancel, expiry, plan edit, hash mismatch, SERVICE approver, identity in body, missing role, unacknowledged condition, HIGH-risk two-approver rule, kill switches, changed live state, unknown concurrency, Airflow unavailable.

4c. Failure handling. RECOVERY_FAILED → re-investigation → escalation at max cycles; UNCERTAIN dispatch and reconciliation; startup reconciliation; RETRY_FAILED_DAG_RUN; fix-applied attestation loop; verification outcomes.

Tests: every invariant I1–I18 maps to at least one named test; plus full scenarios 1–8 and 9, 11, 12 from Part R against fake Airflow; request-log assertions (DRY_RUN makes zero mutating calls; no second dispatch on double submit; no resend after UNCERTAIN; only enumerated tasks cleared).

Gate: pytest green and an invariant-to-test mapping table in the report. Stop.

Phase 5: Persistence, API, auth, UI, notifications

Build: SQLAlchemy models/repository (incidents, evidence, reports, plans, approvals, audit, feedback, principals); all endpoints in Part O with authentication and roles; HMAC webhook; optional poller; Streamlit pages in Part P with the remediation panel, confidence trio, remediation class, and banners; notifications; startup validation from B5.

Tests: every endpoint; auth matrix (VIEWER/ENGINEER/APPROVER/ADMIN × HUMAN/SERVICE, pipeline-approver membership); webhook signature; approve endpoint ignores body identity, returns 409 on stale hash/version, enforces TTL; audit endpoints; startup refuses unsafe configuration combinations; both servers start.

Gate: pytest green. Run instructions. Stop.

Phase 6: Evaluation, remaining scenarios, README, live kit

Build: all Part R scenarios; evaluation framework (Part S) with the mock caveat; full security test suite; README; .env.example, Dockerfile, docker-compose; optional demo/live_test/ kit.

README must include Mermaid diagrams and sections: overview and positioning statement, problem, architecture (investigation vs healing boundary and the trust-boundary diagram), why adapters, capability discovery, evidence model and provenance, taxonomy, hypothesis loop, state abstraction, rerun safety rule table, remediation classes and eligibility table, deterministic action selection, recovery scope, remediation confidence, approval workflow and auth providers, policy and live re-validation, executor write-ahead and idempotency, verification and its limits (state-only), re-investigation and cycle limit, kill switches and modes, security model (PII, secrets, injection, SQL, auth, HMAC), Airflow least-privilege roles, first-live-test procedure, generic onboarding, API, UI, demos, evaluation (with caveat), installation, env vars, running locally, running tests, adding a new platform (adapter + RemediationExecutor, core untouched), limitations, roadmap.

Gate: pytest green; all demos run in DEMO MODE; hero demo documented step by step. Stop.

PART V: FINAL VALIDATION CHECKLIST (prove each with test output)
 core/, agent/, tools/, security/ import nothing from actions/, adapters, or platform SDKs
 core/remediation/ has no execution capability
 Read client is GET-only; AirflowActionClient constructed only in actions/
 LLM-facing registry has zero mutating tools
 Capability-aware tool selection; no fabricated evidence
 Normalization keeps raw and normalized signals; provenance on every evidence item
 Freshness and reliability tracked; mismatched evidence excluded from confidence
 Watermark optional; five state statuses distinct
 Rerun safety deterministic with rule trace; LLM cannot override
 Diagnostic confidence and remediation confidence deterministic; LLM cannot raise either
 Remediation class correct for every row of the L1 table
 Action, scope, target, and task list chosen by code; LLM cannot change them
 Only two actions exist; no trigger/pause/mark-success anywhere
 Plans always requires_approval=true; hash server-computed; executor recomputes it
 Only authenticated HUMAN approvers can approve; body identity ignored; demo auth impossible in LIVE
 Rejected/expired/cancelled/blocked plans never execute; expiry enforced at execution time
 UNSAFE/UNKNOWN rerun safety blocks; no override
 Live-state re-validation blocks changed worlds; executed set == approved set == live set
 Executor is write-ahead, single-use, idempotent; ambiguous dispatch never resent
 Fail-closed tests pass for every Rule 7 example
 DRY_RUN default; kill switches work
 Verification outcomes work; state-only limitation documented; bounded re-investigation; escalation after max cycles
 Audit chain complete and tamper-evident; hero audit sequence matches
 SQL, injection, PII, secrets tests pass; webhook HMAC enforced
 Grounding blocks COMPLETE on unsupported claims
 Feedback, dedup, NO_ACTION_REQUIRED, and manual-fix loop work
 All demos run in DEMO MODE with mock data labeled; hero demo works end to end
 ExamplePlatform works with zero core changes; healing NOT_APPLICABLE for it
 pytest passes; README complete
PART W: FINAL OUTPUT

Provide: project structure; architecture explanation (investigation vs healing boundary, trust-boundary diagram); adapter and executor explanation; capability model; evidence and state models; rerun safety; remediation classes, confidence, and action selection; approval workflow and auth; policy and live re-validation; executor semantics; verification and its limits; agent reasoning flow; security model; how to run locally; demo commands (hero first); test results mapped to invariants I1–I18; one example triage report with remediation plan; one example evidence trail; the hero demo audit chain; how to run the optional local live test; how to add a new platform; known limitations; future roadmap.

Most important: build the actual application. Do not stop at architecture. Do not let the LLM mutate or choose anything executable. Do not execute without explicit, authenticated human approval of the exact plan. Do not fabricate evidence. Do not make watermark mandatory. Fail closed.

PART Z: VERSION 2 — EVERY PLATFORM, BROADER HEALING (PARTLY IN FORCE: see the approval record in Z0)

Z0. Status and how this Part takes effect

This Part is a draft written on 2026-12-21 at the project owner's request ("make the agent work as we discussed for every platform"). It is not in force. Until the owner approves a subsection, Parts A to X govern exactly as written, and nothing in this Part may be built.

- The owner approves this Part one subsection at a time. Each approval is recorded here as "Approved <date>" under that subsection's heading, and only then do the amendments it lists (Z10) take effect.
- A subsection that is not approved changes nothing, even if a later subsection that depends on it is approved.
- Open questions (Z9) must be answered before the subsection that depends on them is approved.

Approval record. On 2026-12-21 the owner said "go with your recommendations" for this Part. Recorded accordingly:
- Approved 2026-12-21: Z0, Z1, Z2, Z3, Z4, Z7, Z8 (I29, I30, I31), Z9 answers 1 to 4 and 6, and the Z3 and Z4 rows of Z10.
- Approved 2026-12-21 (owner: "Approved"): Z11, automatic registration and continuous monitoring, with I34.
- Not approved (not in force, not to be built): Z5, Z6, Z8 (I32, I33), Z9 answer 5 beyond what it records, and the Z5 and Z6 rows of Z10. They are approved separately when their phases (5 and 6) come up.

Z1. Goal

The V1 agent detects, diagnoses and, after approval, reruns failed Airflow tasks. Version 2 keeps that model and widens it in two directions:
- Platforms: the same detect, diagnose, approve, heal, verify loop for every supported orchestrator, not only Airflow.
- Healing: more failures end healed after approval: fewer reruns are blocked for lack of proof, and code and configuration failures can be fixed through a reviewed change.

It does not widen what the agent may do without a person. Every change still needs a named HUMAN approver to approve the exact plan.

Phases (each ends with pytest green on memory and SQLite, a demo, and a report, as in Part T; Postgres too when the store, the executor, approvals or the audit chain change):

| Phase | Content | Subsection |
|---|---|---|
| 0 | This Part, reviewed and approved | Z0 to Z10 |
| 1 | Fewer blocked reruns (all platforms that heal) | Z4 |
| 2 | Platform-neutral connections and credentials | Z3.2 |
| 3 | Databricks Jobs: read adapter, repair-run executor, re-validation, verification | Z3.3, Z3.4 |
| 4 | Further platforms, one at a time, in the order the owner names (Z9) | Z3.3, Z3.4 |
| 5 | Code and configuration fixes through pull requests | Z5 |
| 6 | Allowlisted setting changes | Z6 |

Z2. What does not change, on any platform

These hold for every platform and every remediation kind in this Part. Nothing in Z3 to Z6 may weaken them.
- Rule 1: investigation is read-only.
- Rule 2: the LLM produces data; only the executor (Z3, Z6) or a person (Z5) causes a change, after approval.
- Rule 3: approval is explicit, authenticated, human, by a listed APPROVER, for the exact plan hash, within its validity window, single-use (L5). An ADMIN alone never approves.
- Rule 4: no fabricated evidence. LLM output, drafted diffs and owner declarations are never evidence.
- Rule 5: no watermark assumption.
- Rule 6: healing is off by default, globally, per pipeline and per platform; DRY_RUN is the default mode.
- Rule 7: fail closed. Any error, ambiguity or unreadable state in a healing path is BLOCKED.
- Rule 8: deterministic code chooses the action, scope, target and enumerated list; Z5 adds one narrow exception, stated there.
- Live re-validation immediately before every change (L7), write-ahead and at-most-once execution (L8), verification and bounded re-investigation (L9, L10), the hash-chained audit trail (C11), separate read and write identities (B4), credentials never shown, logged or sent to a model (B5), one deployment per customer (A8).

Z3. Every platform (amends A4, B2, B4, B5, J, L2, O, P)

Z3.1 Which platforms

- Supported in V2, in this order: Airflow (done), Databricks Jobs, then the platforms the owner names in Z9, one at a time.
- A platform becomes supported only when all of these exist: a read adapter (PipelineAdapter), a RemediationExecutor (or none, and then healing is NOT_APPLICABLE for it), contract tests against recorded API responses of a pinned API version, the architecture tests unchanged and green, and a DRY_RUN and a LIVE hero run against a throwaway or owner-designated sandbox of that platform. Never against a shared or production environment first.
- No platform SDK is added, as in V1: every platform is reached over its REST API with httpx. Token acquisition (for example OAuth client credentials for Azure or Databricks service principals) is done with httpx inside the adapter or actions/ module that needs it.
- core/, agent/, tools/ and security/ stay platform-independent (B2). "No if platform == ..." in core still holds.

Z3.2 Connections and credentials (Phase 2)

- Connect Airflow becomes Connect a platform. A connection has a platform (airflow, databricks, ...), a base URL, a read identity and, optionally, a write identity. /airflow-connections stays as an alias of /connections?platform=airflow for one release.
- Every B4 and B5 rule applies per connection, unchanged: write identity different from read identity; env: references only from the allow lists; credential version and keyed fingerprint bound to the approval and checked again at policy, at live re-validation and immediately before dispatch; a write-access check that changes nothing; rotation and removal block unexecuted plans; nothing ever falls back to another connection.
- The write-access check uses the platform's own no-change preview where one exists. Where none exists, it reads, as the write identity and through read-only requests only, the platform's own permission record for the onboarded pipeline (for example the Databricks job's permissions) and verifies that the identity holds the permission the recovery action needs. Where neither is possible, write access stays "not verified", and approval, policy and live re-validation refuse every plan on that connection (Z9, answer 4).
- Read-only requests. V1 says the read client sends only GET. Some platforms read through POST (for example Azure Data Factory's activity-run query). The read client of such a platform may send POST only to a fixed list of read-only endpoints named in code, each with a test asserting the list; every other non-GET request is impossible in the read client, as in V1.
- Schema change: a new schema version with the README's ALTER statements, as B6 requires. No automatic migration.
- Built 2026-12-21 (Phase 2): schema version 5 (airflow_connections.platform, default airflow; the table keeps its name), PlatformDriver in api/platforms.py with the Airflow driver, POST/GET /platform-connections and /platform-connections/{id}/... with /airflow-connections as the alias (named /platform-connections, not /connections: the architecture scan forbids the text /connections anywhere in source, because it is Airflow's API for changing Airflow Connections, which the agent never calls), GET /platforms, the read_only_guard of adapters/base/read_only.py, and the page Connect a platform. Only Airflow has a driver until Phase 3. Named tests in tests/integration/test_platform_connections.py.

Z3.3 Recovery actions per platform (amends L2)

The ActionType names stay intent-level and platform-neutral: RETRY_FAILED_TASK and RETRY_FAILED_DAG_RUN (read "run" for "DAG run"). Each executor maps them to one native operation, recorded in its ActionSpec:

| Platform | RETRY_FAILED_TASK / RETRY_FAILED_DAG_RUN maps to | Recovery kind |
|---|---|---|
| Airflow | clearTaskInstances, only_failed, enumerated instances | IN_PLACE |
| Databricks Jobs | runs/repair with rerun_tasks = the enumerated failed tasks of the same job run | IN_PLACE |
| AWS Glue workflows | ResumeWorkflowRun with the enumerated failed node ids | IN_PLACE |
| Azure Data Factory | createRun with referencePipelineRunId = the failed run, isRecovery and startFromFailure | LINKED_NEW_RUN |
| Dagster | re-execution of the failed run from failure, with the enumerated failed steps | LINKED_NEW_RUN |
| Prefect | to be decided when Prefect is scheduled (Z9) | to be decided |

- IN_PLACE: the existing run is recovered, as in V1.
- LINKED_NEW_RUN: the platform recovers only by starting a new run that references the failed run and re-executes only its failed steps. L2's "neither creates a new DAG run" is amended to allow this, and only this: the new run must name the failed run as its parent; it must re-execute only the enumerated failed steps; the plan says so in plain words; the risk level is at least MEDIUM; live re-validation also checks that no recovery run of the same failed run already exists; verification follows the new run's id, which the executor records at dispatch.
- A plain "start the job again" with no link to the failed run (for example a single Glue job, or a Databricks job without repair) is not a V2 action. Such failures stay manual unless the owner decides otherwise (Z9).
- Every L2 prohibition stays, on every platform: no trigger of an unrelated new run, no pause or unpause, no marking success or failed, no deleting runs or metadata, no acting on a pipeline other than the incident's, no shell, no SQL or DML. Setting Variables and editing code are amended only as Z5 and Z6 say.

- Built 2026-12-22 (Phase 3, Databricks Jobs, built, not yet verified live; not supported until the LIVE sandbox repair passes: Z3.1's recorded contract tests and the sandbox DRY_RUN and LIVE hero runs are still to come). Sandbox (owner, 2026-12-22): the owner's existing workspace, limited to the throwaway job triage_dbx_job in schema triage_demo (demo/databricks_job/); credentials are two personal access tokens, read and write identities different. Read side: adapters/databricks/ (Jobs API 2.2, GET only; job id = pipeline, job run id = execution, task_key = task; try number = attempt_number + 1). A Databricks run has no comparable date, so a later run never confirms a fix (L10 stays unreadable). INFERRED cause-cleared evidence: other tasks of the same run on the same compute that succeeded after the failure. Write side: actions/databricks_actions.py: POST /api/2.2/jobs/runs/repair with exactly the enumerated task keys, latest_repair_id from a pre-flight read of the run as the write identity, rerun_all_failed_tasks and rerun_dependent_tasks false, no parameter overrides; the pre-flight read must show the run failed and the failed and upstream_failed task runs equal to the approved list (task and try number), else nothing is sent. Write-access check (Z3.2, Z9 answer 4): as the write identity, SCIM Me and the job's permissions (GET), verified only for CAN MANAGE RUN or higher; whether an identity holding only CAN MANAGE RUN may read the permissions is to be recorded in the sandbox. Response shapes come from the Jobs API 2.2 reference and the Databricks SDK for Python, not yet from recordings. Named tests: tests/unit/test_databricks_jobs.py, tests/integration/test_databricks_hero.py.

Z3.4 Re-validation, verification and detection per platform

- Each executor provides the L7 live reads for its platform: the run still failed; every enumerated task in its observed state and attempt; the live failed set equal to the approved list; no overlapping run the concurrency policy forbids. A platform that cannot answer one of these reads is BLOCKED (Rule 7).
- Each platform provides the L9 verification reads (task and run terminal states). Verification stays state-only unless a declared check task (L9a) covers the data.
- Failures arrive by the platform's own notification (signed webhook, verified per platform) or by the read-only poller. An unsigned notification is accepted only in DEMO_MODE, as in Part M.

Z4. Fewer blocked reruns (Phase 1; amends L1, L10, F, C12)

Z4.1 Wait and propose again

Some failures are reruns waiting for a cause to clear: an overlapping run still active, an upstream task not yet succeeded, a transient infrastructure or throttling failure with no cause-cleared evidence yet.
- Such an incident moves to a new state, AWAITING_CAUSE_CLEARED, instead of MANUAL_FIX_REQUIRED or BLOCKED. Every other state rule of C12 is unchanged.
- The agent re-collects the relevant evidence read-only every WAIT_RECHECK_MINUTES (default 10) for at most WAIT_RECHECK_FOR_HOURS (default 24).
- When cause-cleared evidence appears (L1, with its basis and conditions), the agent proposes a plan and requests approval as usual. It never executes on its own; nothing is approved by waiting.
- When the window ends without it, the incident becomes MANUAL_FIX_REQUIRED with the reason, and a person is notified.
- Each automatic re-check counts toward no healing cycle, but writes an audit event, and the poll respects every platform rate limit. The re-investigation that follows a cleared cause is a new investigation cycle, like the manual-fix loop (L10); healing cycles still count executions only.
- The window is counted from the first time the incident started waiting; a re-investigation that waits again never extends it. A run that is no longer failed (changed outside the agent) also ends waiting; an unreadable run concludes nothing.
- Built 2026-12-21: AWAITING_CAUSE_CLEARED, WAIT_RECHECK_MINUTES (default 10, 0 = only the Re-check button), WAIT_RECHECK_FOR_HOURS (default 24), audit event CAUSE_RECHECK_COMPLETED; named tests for I30 in tests/integration/test_waiting_for_cause.py.

Z4.2 State mechanisms read, not assumed

V1 gives rule R9 (UNKNOWN) to every task with a concrete state mechanism, because state reads are not fed into rerun safety.
- Readers for state mechanisms are added per platform where the platform or a declared read-only source can show them: a watermark or control-table row through a SELECT that passes the SQL policy (Part M), a Delta table version, a Kafka consumer offset, a job state.
- StateEvidence (C4) from these readers feeds the rerun-safety engine. The rules of Part F are unchanged: a reader that shows AVAILABLE_BUT_UNCHANGED can satisfy R12; UNAVAILABLE or UNKNOWN still gives R9; nothing is assumed.
- Each reader is read-only, has a fixed query or endpoint, and is tested against recorded responses.

Z4.3 Making safety provable for more tasks

- The [triage] marker helper (dag_helpers/triage_marker.py) is offered per platform (Airflow tasks, Databricks notebooks, Glue scripts), with the same marker format and the same most-conservative-wins reading.
- Owner idempotency declarations (F1) and check-task declarations (L9a) work on every platform, unchanged.

Z5. Fixes through pull requests (Phase 5; amends Rule 2, Rule 8, L2)

For CODE_LOGIC_BUG, SOURCE_SCHEMA_DRIFT, CONFIGURATION (wrong_parameter, when the parameter lives in code), RESOURCE_QUOTA (memory, when the setting lives in code) and IMPORT_FAILURE, the agent may propose the fix as a pull request.

- New remediation kind CODE_CHANGE_PROPOSAL. It is not an ActionType: the executor never applies it, and no orchestrator is called.
- Repository and paths. A HUMAN ADMIN registers, per pipeline, the Git repository and the paths the agent may change. A diff touching any other path, any CI or workflow file, any dependency manifest, or any file containing credentials is refused by code, not by the model.
- Drafting. The LLM drafts the diff, only with LLM consent for the connection (B3). Deterministic checks then run, and any failure discards the draft: paths within the allowlist; at most PR_MAX_CHANGED_LINES lines (default 40); the secret scrubber finds nothing; Python files pass ast.parse; no new network address, credential, shell or SQL statement introduced. A discarded draft leaves the incident MANUAL_FIX_REQUIRED with the reason.
- Rule 8 exception. The LLM may draft the content of a diff. It never chooses the repository, the paths allowed, the branch, the reviewers or anything the executor runs, and its diff becomes effective only through a human merge in the Git host.
- Approval, step 1 (in the agent). A listed APPROVER approves opening the pull request for the exact diff, bound by hash like any plan. Only then the agent pushes a branch named triage/<incident_id> and opens the pull request. It never pushes to the default branch and never merges.
- Approval, step 2 (in the Git host). A person reviews and merges under the repository's own branch protection. Before opening, the agent checks read-only that the default branch requires a review; if not, it opens nothing and says why.
- Git credentials. A dedicated token that can create branches and pull requests only, saved like write credentials (B4, B5): typed and encrypted or an allowed env: reference, fingerprinted, rotatable, never shown.
- After the merge. The agent never assumes the fix is deployed. It waits (Z4.1) until the platform shows the new code (a new DAG or job version, or the file content changed), then the L10 fix confirmation applies, and the rerun is a separate plan with its own approval. Approving the pull request never approves the rerun.
- The diff is shown inert (Part H display rules). It is never evidence.

Z6. Allowlisted setting changes (Phase 6; amends L2)

For CONFIGURATION failures caused by a missing or wrong non-secret setting (an Airflow Variable, or a platform's equivalent such as a job parameter), a new ActionType SET_PIPELINE_SETTING may be added.
- A HUMAN ADMIN allowlists, per pipeline, the exact setting names the agent may set. Names that look like secrets (password, secret, token, key, credential, dsn, conn and similar) can never be allowlisted.
- The value is never chosen by the LLM (Rule 8). It comes from a person: the engineer proposes it on the Solution card, and the approver sees the old and the new value.
- Unlike a clear, this can be undone: the plan records the old value, and a rollback plan (restoring it) can be approved the same way.
- The write identity needs permission to edit settings, which is broader than clearing. It is a separate write identity, saved and checked like any other (B4), and the healing checklist says so.

Z7. What stays manual on every platform

These are never healed by the agent, in any phase:
- Credentials, permissions and connections: expired or wrong credentials, permission denied, missing connections. The agent never holds administrative access to secrets or permissions.
- Data repair: corrupted data, data-quality violations, volume anomalies. At most a Solution card describes the steps.
- Unknown causes, and any remediation with LOW remediation confidence.
- Reruns that are UNSAFE (for example a partial write on a non-idempotent task). The fix is making the task idempotent, which may be a Z5 pull request.
- Every L2 prohibition listed in Z3.3.
For these the agent diagnoses, writes steps, waits for "fix applied", re-checks, and then proposes the rerun for approval, as in V1 (L10).

Z8. New invariants (each requires a named test when its phase is built)

- I29 Every platform: each executor acts only on the enumerated list; its read client sends no request outside GET and its named read-only POST list; each L7 read that fails gives BLOCKED; a LINKED_NEW_RUN dispatch names the failed run as parent and runs only the enumerated steps; no fallback to another connection or platform.
- I30 Waiting: AWAITING_CAUSE_CLEARED never executes anything; re-checks are read-only and audited; the window ends in MANUAL_FIX_REQUIRED; approval is still required after cause-cleared evidence appears.
- I31 State readers: Part F's outcomes are unchanged for every rule; UNAVAILABLE and UNKNOWN state never become unchanged; each reader's query passes the SQL policy.
- I32 Pull requests: the agent never merges, never pushes to the default branch, never opens a pull request without the approval of the exact diff hash or without branch protection requiring review; refused paths, oversize diffs and secrets discard the draft; approving a pull request never approves a rerun; the Git token never appears anywhere B5 lists.
- I33 Setting changes: only allowlisted names; secret-like names cannot be allowlisted; the LLM never supplies a value; the old value is recorded and a rollback plan exists.

Z9. Open questions for the owner

1. Which platforms come after Databricks Jobs, in what order, and which test accounts (Azure, AWS, a Dagster or Prefect instance) are available? Each costs money or setup.
2. Is LINKED_NEW_RUN (Z3.3) acceptable, or should V2 heal only platforms that recover in place?
3. Should single jobs that can only "start again" (no repair, no parent link) stay manual (this draft) or get a separate, riskier action?
4. Where the platform has no no-change preview, may write access be used while "not verified" (Z3.2)?
5. Which Git host(s) for Z5 (GitHub, Azure DevOps, GitLab, Bitbucket), and is the agent-side approval before opening a pull request wanted, or is review in the Git host enough?
6. For Z6, who supplies a setting's value: only the engineer, or also a value read from the setting's own history?

Answers (owner, 2026-12-21: "go with your recommendations"):
1. Databricks Jobs next. The platform after it is chosen when Databricks is done, among those with a test account available then; ADF or Glue is preferred. No platform is built without a sandbox to test it on.
2. Yes, LINKED_NEW_RUN is acceptable, only under every limit of Z3.3.
3. They stay manual.
4. No. Write access must be verified, by a no-change preview or by the read-only permission check of Z3.2; otherwise nothing on that connection can be approved.
5. Partly answered: the agent-side approval of the exact diff before a pull request is opened is wanted (Z5 as drafted). The Git host is decided when Phase 5 starts (this repository is on GitHub). Z5 stays not approved until then.
6. Only a person (the engineer proposes, the approver sees the old and new value). Never a value read from history or chosen by the LLM. Z6 stays not approved until Phase 6.

Z10. Amendments that take effect on approval

| Subsection | Amends |
|---|---|
| Z3 | A4 (V1 scope), B2 (boundaries per platform), B4 and B5 (per connection), J (one adapter per platform), L2 (recovery kinds, LINKED_NEW_RUN), O (/connections), P (Connect a platform) |
| Z4 | C12 (AWAITING_CAUSE_CLEARED), L1 and L10 (waiting instead of manual), F (state readers feed the engine; rules unchanged), R (scenario 12, overlapping run still active: the class stays BLOCKED and the incident waits; nothing runs) |
| Z5 | Rule 2 and Rule 8 (drafted diffs, merged only by a person), L2 (Git operations, limited to branch and pull request) |
| Z6 | L2 (one more ActionType), L1 (CONFIGURATION may be AUTOMATABLE through it) |

Every other Part stays as written. Where this Part and an earlier Part disagree, the earlier Part governs until the subsection here is approved. Approved subsections are listed in Z0's approval record.

Z11. Automatic registration and continuous monitoring (amends N, P, Q, B5; approved 2026-12-21)

Approved 2026-12-21: the owner answered "Approved" to: automatic registration with every answer "Don't know" and healing off, the poller on by default with one read per connection, and suggested answers that count only when a person confirms them.

Z11.1 Automatic registration
- With AUTO_REGISTER_PIPELINES=true (default), the server registers every DAG the read account of a connection can see that is not yet registered anywhere. This happens right after a connection is saved, and then every AUTO_REGISTER_MINUTES (default 60; 0 = only when a connection is saved). The listing is the same read-only one as Connect (up to its cap); nothing but GET is sent.
- Such a registration has every task answer "Don't know" (so rerun safety is UNKNOWN for every task, Part F), healing off, no allowed actions and no approvers, and the connection's environment. It can be diagnosed and guided, never healed, until people answer and an admin sets healing up (Part Q checklist, I22).
- It is audited as PIPELINE_REGISTERED with actor SYSTEM and auto_registered=true. It sends no notice (as importing does not, Part Q).
- It never changes an existing registration (answers, switches, allowed actions, approvers, declarations), never takes a DAG registered from another connection (A8: skipped, never a 409 loop), and never unregisters a pipeline whose DAG disappeared. A deleted connection is never swept.
- LLM consent is unchanged (B3): auto-registered pipelines follow their connection's consent.

Z11.2 Continuous monitoring
- POLLER_ENABLED now defaults to true (POLL_INTERVAL_SECONDS, default 60).
- For each connection, one sweep sends one GET listing failed task instances across all DAGs that started within POLL_LOOKBACK_HOURS (default 24), through the documented ~ wildcard. Only task instances of pipelines registered from that connection are considered.
- For each failed DAG run not yet seen, one GET reads the run. Only a run in the failed state is passed to intake; a run still running is read again in a later sweep. At most POLL_MAX_NEW_RUNS (default 20) runs are read per connection per sweep; the rest wait for the next sweep.
- Pipelines registered without a connection keep the per-pipeline read of V1.
- Intake is the webhook's: deduplication (Part N) makes a repeated sighting a no-op. The poller reads only; it never approves, executes or changes anything, and a failed read of one connection never stops the others.
- GET /monitoring (any signed-in principal, read-only) shows whether the poller and automatic registration are on, their intervals, and per connection the time and result of the last sweep (counts and a fixed-text reason only, never a response body). The Overview page shows it.

Z11.3 Suggested answers
- For each task, the server may suggest answers from the task's operator class as Airflow reports it (class_ref.class_name), using a fixed table in code: a sensor (class name ending in Sensor), an SQL check operator (SQLCheckOperator, SQLValueCheckOperator, SQLIntervalCheckOperator, SQLThresholdCheckOperator, SQLColumnCheckOperator, SQLTableCheckOperator) or EmptyOperator suggests "Writes nothing", "Safe to run twice: yes" and "Remembers nothing". No other operator gets a suggestion, and "Two runs at once?" is never suggested. The LLM never suggests an answer.
- A suggestion is shown as a suggestion, with its reason ("suggested from the operator <class>; confirm only if true"). It is never saved by itself and is never part of a registration, a policy or rerun safety. It counts only when an ENGINEER or ADMIN saves the answers (Register this pipeline), as any answer does; the audit records which saved answers had been suggested.
- An answer a person already saved is shown instead of a suggestion: a suggestion only fills a field whose saved answer is "Don't know".

Z11.4 Invariant I34 (each requires a named test)
- automatic registration registers only unregistered DAGs, with every answer unknown, healing off and no approvers, audited as SYSTEM, sends only GET and no notice, and is off with AUTO_REGISTER_PIPELINES=false;
- it never changes an existing registration and never takes a DAG registered from another connection;
- the poller sends one cross-DAG GET per connection per sweep, considers only that connection's registered pipelines, passes only failed runs to intake, respects POLL_MAX_NEW_RUNS, and never opens a second incident for the same failure;
- suggestions come only from the fixed table, never for "Two runs at once?", are never saved without a person, never replace a saved answer, and never change rerun safety until saved.
