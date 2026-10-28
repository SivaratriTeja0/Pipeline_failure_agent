# New-user readiness: read-only assessment (2026-10-21)

Scope: can a brand-new outside user get their own failed Airflow pipeline diagnosed (and later fixed) with this
agent? Answered from the repository at `72cd968` plus the uncommitted ETL kit. Nothing was run, no server or
container was started, no LLM was called and no code was changed. Where no evidence was found, it says "not found".
Line numbers refer to the tree at the time of writing.

Severity: **P0** = blocks a safe outside-user test, or a security exposure as soon as a second, untrusted user
exists. **P1** = a user will very likely get stuck, or misread state in a way that matters. **P2** = friction, wording
or documentation drift.

---

## Q1. How can an outsider access our agent?

### (a) Direct answer

Today they can't. Every published port is bound to 127.0.0.1, and the only sign-in that works out of the box is the
demo header, so the system is a single-machine, single-team tool. Letting an outsider in would take hosting with TLS
(none exists in the repo), token/password auth (built: accounts are created only by the operator through a CLI),
and above all **tenant isolation, which does not exist**. Every signed-in user sees and can use every connection,
pipeline, incident, report, audit entry and approval, and any ENGINEER can make the server send any server environment
variable to a URL they choose.

### (b) Evidence

**Network exposure**
- docker-compose publishes `127.0.0.1:8000` (API), `127.0.0.1:8501` (UI) and, with the demo profile, `127.0.0.1:8081`
  (fake Airflow) (`docker-compose.yml:24-25, 43-44, 57-58`). Inside the containers the servers bind 0.0.0.0
  (`Dockerfile:43`, `docker-compose.yml:36`), so only the compose port mapping keeps them local.
- The ETL live kit publishes Airflow on `127.0.0.1:8080`, the agent on `127.0.0.1:8100` and the UI on `127.0.0.1:8502`.
  The warehouse has no host port (`tests/eval/test_etl_kit.py:91-96`).
- The image defaults are `DEMO_MODE=true`, `AUTH_PROVIDER=demo`, `HEALING_ENABLED=false` and
  `HEALING_EXECUTION_MODE=DRY_RUN` (`Dockerfile:37-41`).

**Reachable without authentication**
- `GET /health` has no auth dependency (`api/routes.py:400-405`). It returns the DB status, API version, mode banners
  (auth provider, DEMO/DRY_RUN/MOCK), platform list and server time.
- `/docs`, `/redoc` and `/openapi.json`: FastAPI's defaults are left on (`api/routes.py:222`, no `docs_url=None`).
  The full API schema is public. No test covers this: not found.
- `POST /auth/login` (`api/routes.py:416`), rate-limited to 10 attempts per minute per client IP
  (`LOGIN_ATTEMPTS_PER_MINUTE`, `api/routes.py:414`).
- `POST /webhooks/failure` takes no principal, but needs a valid HMAC signature unless DEMO_MODE is on
  (`api/webhooks.py:1-45`, `api/routes.py:734-760`).
- Every other route depends on `authenticated` / `require(...)` (`api/routes.py:256-277`). `/metrics` needs a reader
  (`api/routes.py:1062`).

**Authentication**
- Providers: `DemoAuthProvider` (a fixed set of principals chosen by the `X-Demo-Principal` header) and
  `TokenAuthProvider` (hashed bearer tokens plus optional password sign-in) (`security/auth.py:92-150, 447-487`). OIDC is
  not built; it is listed on the roadmap (`README.md`, Roadmap).
- Demo auth is refused when DEMO_MODE=false and under LIVE, both by the constructor (`security/auth.py:133-137`) and by
  startup validation (`core/config.py:197-198, 218-219`).
- Users are created only on the server, with `python -m api.cli create-principal` / `set-roles` / `set-password` /
  `disable-principal` (`api/cli.py:7, 84-101`). There is no API or UI for user management (no `/principals` route in
  `api/routes.py`).
- Password rules: at least 12 characters (`security/auth.py:227, 372`) and the new one must differ from the old
  (`:393`). Hashed with scrypt (`:231`). Lockout: 5 failures lock the account for 15 minutes (`security/auth.py:354-355,
  422`). Sessions last 480 minutes (`:353`), are revoked on logout and on a password change (`api/routes.py:447-487`), and
  every failure is audited.
- Streamlit session: the bearer token is held in `st.session_state` on the Streamlit server
  (`frontend/streamlit_app.py:40, 364, 377`). A browser refresh means signing in again. Any 401 signs the user out
  locally (`:55, 1304`).
- CORS: no CORSMiddleware is installed (not found in `api/`). Browsers call the UI, and the UI server calls the API
  server-side, so CORS is not needed today.
- Rate limits: sign-in (above) and failed-run listings, 12 per minute per connection and principal
  (`api/connections.py:92`, `api/routes.py:1056`). Nothing else is limited: triage, connect, import and the webhook
  are not.

**Tenant isolation: none**
- The role groups are `READERS = frozenset(Role)` (everyone) and `ENGINEERS = {ENGINEER, ADMIN}`
  (`api/routes.py:77-78`). No route filters by owner or team.
- `GET /airflow-connections` returns every connection, with its name, base URL and `created_by`
  (`api/routes.py:987-989`, `api/connections.py:179-180`). Connections record `created_by`
  (`api/connections.py:153`), but it is never used for access control.
- Pipelines are keyed by `pipeline_id` (the dag_id) in one global table (`database/repository.py:510-528`).
  `GET /pipelines`, `/incidents`, `/reports`, `/triage/{id}`, `/incidents/{id}/evidence-view`, `/incidents/{id}/audit`,
  `/audit/verify`, `/approvals/pending` and `/evaluation/feedback` are open to any reader.
- Any ENGINEER can use another user's connection, with its stored read credentials. They can list its DAGs, import
  pipelines from it and diagnose its failed runs (`api/routes.py:972-1058`): every engineer is reusing someone else's
  Airflow credentials.

**User-supplied URL (SSRF)**
- `security/url_safety.py:1-145`:
  - only http/https are allowed;
  - no credentials, query or fragment in the URL;
  - link-local and cloud-metadata addresses are always refused;
  - loopback, private and other non-global addresses are refused unless the host is in `AIRFLOW_ALLOWED_HOSTS`, and
    loopback also needs DEMO_MODE;
  - every resolved address is checked.
- `adapters/airflow/safe_http.py:1-80`:
  - re-resolves and re-checks on every request (DNS rebinding);
  - pins the request to the checked IP while keeping the Host header and SNI;
  - refuses other hosts and follows no redirects;
  - caps responses at 5 MB, with 15 s / 5 s connect timeouts.
- Tests: `tests/security/test_guided_fix_security.py:162-222`, covering unsafe URLs, the allowlist, metadata, pinning,
  rebinding, redirects and oversize responses.
- Private-network Airflow: the request is refused with "'<host>' resolves to a private or internal address; add the
  host to AIRFLOW_ALLOWED_HOSTS to allow it" (`security/url_safety.py:86-88`). If the address is allowed but the agent
  cannot route to it, the error is "Airflow unreachable: <ExceptionName>" (`adapters/airflow/client.py:174-176`). No
  agent-side connector, tunnel or push mode exists (not found). The only push path is the webhook, which still needs the
  agent to read Airflow back for evidence.

**Data that leaves the system**
- **LLM provider (Anthropic or OpenAI):** only with `ALLOW_LIVE_LLM=true` plus call/cost caps and prices
  (`core/config.py:102-103, 179-180, 203-213`). Evidence is sent masked and delimited (`agent/llm_provider.py:11`).
  The DAG-code excerpt is sent only with `SEND_CODE_EXCERPT_TO_LLM=true` (SPEC Part H).
- **Notifications (Slack or SMTP):** turned on server-wide by env (`notifications/notifier.py:117-126`). A triage
  notification carries the pipeline, task, category, confidence, the **root-cause text**, the class, rerun safety and
  llm_mode (`notifications/notifier.py:138-146`). An approval request carries the target dag_id/run and task ids
  (`:149-160`).
- **Consent:** not found. There is no per-user or per-connection record that a user agreed to send their (masked) logs
  to an LLM vendor or their incident text to a Slack or email channel. It is one operator switch for everyone. The
  README states the flow (`README.md`, Limitations, OpenAI bullet) but nothing records agreement.

### (c) Gaps and risks

| # | Sev | Gap |
|---|---|---|
| 1.1 | **P0** | **No tenant isolation.** Any signed-in user can read every other user's connections (URLs), pipelines, incidents, evidence (masked logs), reports, audit and approvals. Any ENGINEER can diagnose through another user's connection with their stored credentials. |
| 1.2 | **P0** | **`env:` references can name any server variable.** `SecretStore.seal` accepts any `env:NAME` that matches `^[A-Z_][A-Z0-9_]{0,127}$` (`security/secret_store.py:21, 71-75`). There is no allowlist (not found). An ENGINEER can create a connection to a public URL they control with password `env:SECRETS_ENCRYPTION_KEY`, `env:ANTHROPIC_API_KEY` or `env:WEBHOOK_SECRET`, then press **Test**. The server unseals the value (`:96-100`) and sends it as Basic auth to that URL (`api/connections.py:113-116`). Harmless while only the operator signs in; a credential leak as soon as anyone else can. |
| 1.3 | **P0** | **Global pipeline namespace keyed by dag_id.** Importing a DAG whose id is already registered from *another* connection is not refused: `onboard_pipeline` builds the registration with the new `connection_id`, keeps the old approvers and allowed actions, turns healing off and saves it (`api/routes.py:1018-1050`). `POST /pipelines/register` refuses this (`:524-530`), but the import path does not. The UI offers the button for DAGs marked "registered with another connection" (`frontend/streamlit_app.py:1201-1226`). Staging and production Airflows commonly share dag_ids, so even one team hits this: one import silently re-points the other's pipeline. Not tested (not found). How existing incidents behave after the re-point: not found. |
| 1.4 | P1 | No TLS, reverse-proxy or hosting guidance in the repo (not found). The login rate limiter keys on `request.client.host` (`api/routes.py:421`). Behind a proxy, every user shares one IP, so one person's mistakes can lock everyone out of signing in for a minute. `X-Forwarded-For` handling: not found. |
| 1.5 | P1 | `/docs` and `/openapi.json` are public. |
| 1.6 | P1 | No record of consent for LLM or notification data egress. Notifications are a global channel, so with more than one customer, A's root-cause text goes to the shared Slack or email. |
| 1.7 | P1 | Users can only be created on the server CLI: no self-service sign-up, invitations, password reset or MFA. |
| 1.8 | P2 | `/health` discloses the auth provider, modes and server time without authentication (low sensitivity, but outsider-visible). |
| 1.9 | P2 | The webhook uses one global `WEBHOOK_SECRET` with no replay protection (`README.md`, Limitations). Anyone holding the secret can report failures for any registered pipeline id. |

### (d) Untested

- Exposure of `/docs` and `/openapi.json`.
- An `env:` reference to a server secret, sent to a non-Airflow URL.
- Importing a dag_id already registered from another connection.
- Cross-user visibility: no test asserts isolation, because none exists.
- Login rate limiting behind a proxy.
- Any TLS deployment.

### (e) Recommended changes (not made)

1. **Restrict `env:` references to an allowlist** of names (for example a configured prefix such as `AIRFLOW_CONN_*`, or
   an explicit list), and refuse `SECRETS_ENCRYPTION_KEY`, LLM keys, `WEBHOOK_SECRET`, `NOTIFY_*` and `DATABASE_URL`
   outright. Tests first. This is a safety change, so it gets its own commit.
2. **Refuse importing a dag_id that is registered from another connection** (409, the same as `/pipelines/register`).
   Longer term, key pipelines by (connection_id, dag_id).
3. **Introduce an owner or team** on connections and pipelines, and filter every read and write by it. Until then,
   state in the README that the deployment is single-team: every user is trusted with every connection.
4. Turn off `/docs` and `/openapi.json` outside DEMO_MODE, or put them behind auth.
5. Document a reverse proxy with TLS. Make the login limiter key on a trusted forwarded header only when a proxy is
   configured.
6. Record per-connection consent for LLM egress (default MOCK for that connection until an admin agrees), and allow
   per-pipeline notification routing.

---

## Q2. Are we connecting his Airflow with his credentials? Who is responsible for write?

### (a) Direct answer

Yes for reading. The user types a read account (username and password, or a token) or an `env:` reference on
Connect Airflow; it is stored as Fernet ciphertext or as the variable name, and the agent reads with it, GET only.
Writing uses a separate account that only a HUMAN ADMIN *of the agent* can save. Every approved clear is sent as that
shared service account, not as the approving person, so Airflow's own audit log shows the service account, and only
the agent's audit log shows who approved. For an outside customer, ownership of that write account, its rotation and
accountability for a bad clear are not defined anywhere in the repo.

### (b) Evidence

**Entering credentials and storing them**
- On the Connect Airflow form, a person enters a name, URL, optional web address, environment, and
  "Username and password" or "Token". The caption says: "A value can be an env:VARIABLE_NAME reference. Typed values
  are encrypted at rest and never shown again, logged, or sent to the AI." (`frontend/streamlit_app.py:1160-1187`).
- `POST /airflow-connections` requires the **ENGINEER** role (`api/routes.py:972`). The credentials are sealed by
  `SecretStore.seal` (`security/secret_store.py:63-84`):
  - an `env:NAME` reference stores only the name;
  - a literal value is stored as Fernet ciphertext;
  - a literal value is refused when `SECRETS_ENCRYPTION_KEY` is not set.
- A test plants a credential and shows it appears in no DB plaintext, log, response, audit entry, notification or
  prompt (`tests/security/test_guided_fix_security.py:50`).
- **Credentials are not checked when the connection is saved.** `create` checks the URL and seals the credentials, but
  makes no Airflow call (`api/connections.py:135-160`). A wrong password shows up only on **Test**
  (`api/connections.py:186-196`) or when DAGs are listed.
- Who can see or reuse them: nobody can read them back. Every reader can see that the connection exists, and every
  ENGINEER can *use* it (Q1, 1.1).
- Expiry (Airflow 3 JWT, 24 h default): the agent never calls `/auth/token`, because the read client is GET-only. The
  operator must renew the token (`docs/airflow_compat.md:39`, `README.md`, Limitations). `env:` values come from a
  snapshot of the environment taken at startup (`api/container.py:105, 115`), so **renewing an `env:` token needs a
  server restart**. A typed token can be replaced only by creating a new connection: no "update read credentials" route
  exists (not found). When the token expires, every read fails with "Airflow refused read credentials (401) for <path>"
  (`adapters/airflow/client.py:181-182`).
- **The UI connects Airflow 2 only.** It sends a fixed `"api_version": "v1"` (`frontend/streamlit_app.py:1182`), so an
  Airflow 3 (`v2`) connection can be made only through the API (`api/routes.py:115`).

**Read versus write**

| Operation | Credential | Evidence |
|---|---|---|
| Test, DAG list, import, failed runs, every investigation read, live re-check, verification, DAG-code excerpt | Read account, GET only (request hook refuses anything else) | `adapters/airflow/client.py:161-163, 168-188`; `api/connections.py:186-196` |
| Write-access check when saving write credentials or pressing Test write access (LIVE only) | Write account: `clearTaskInstances` with `dry_run=true` fixed | `actions/airflow_actions.py:104-116, 263-288`; `api/connections.py:198-224` |
| Pre-flight before a real clear | Write account: `clearTaskInstances` with `dry_run=true`; the listing must equal the approved set | `actions/airflow_actions.py:226-236` |
| The approved clear | Write account: `clearTaskInstances` with `dry_run=false`, `only_failed=true`, the enumerated task ids, every `include_*` false | `actions/airflow_actions.py:87-101, 238-250` |

The write client refuses anything except `POST …/clearTaskInstances` before it is sent
(`actions/airflow_actions.py:142-150`).

**Who can do what**
- Save write credentials: HUMAN ADMIN (`api/routes.py:995-1001`). They must be a different Airflow account from the
  read account (`api/connections.py:210-213`).
- Turn healing on or change approvers: HUMAN ADMIN (`api/routes.py:538-541`).
- Global switches: `HEALING_ENABLED`, `HEALING_EXECUTION_MODE=LIVE` and `DEMO_MODE=false` are server environment
  variables, set by whoever runs the server. LIVE also needs `AIRFLOW_WRITE_*` set in the server environment at startup
  (`core/config.py:216-227`), *in addition to* the per-connection write credentials.
- ADMIN is a role in the agent's own user table. Whether it belongs to the customer's organisation or the operator's
  is not defined (not found).

**Identity in Airflow**
- The clear request authenticates as the write account (Basic auth or bearer token,
  `actions/airflow_actions.py:158-172`).
- The request body has no note, comment or approver field (`ClearTaskInstancesBody`, `actions/airflow_actions.py:87-101`,
  `extra="forbid"`).
- What the customer would see in Airflow's audit log: the write user (`triage_writer` in the kit) performing
  `post_clear_task_instances` (`docs/airflow_compat.md:98`). There is no link back to the incident, plan hash or
  approver. Those exist only in the agent's hash-chained audit (APPROVAL_GRANTED and EXECUTION_DISPATCHED, SPEC
  Part R hero sequence).

**Airflow permissions per version** (`docs/airflow_compat.md:61-98`, `README.md` least-privilege table)

| | 2.10.5 (FAB) | 3.3.2 (SimpleAuthManager) |
|---|---|---|
| Read | Viewer | viewer |
| Write | Custom TriageClear (`can_read` on DAGs, DAG Runs, Task Instances and Task Logs; `can_edit` on DAGs, DAG Runs and Task Instances) | user (viewer gets 403 on clear) |
| Write role also allows (probe 2026-10-12) | pause a DAG, mark a task or run failed | pause, mark failed, **trigger runs, delete DAG runs** |
| How to narrow | DAG-level `can_edit` on onboarded DAGs only | FAB auth manager with a per-DAG role (not verified) |

**What the UI tells the user about permissions**
- Connect Airflow says "Read-only credentials are enough to diagnose" (`frontend/streamlit_app.py:1140`).
- The write card says "Separate credentials that may only clear task instances, never the read account…"
  (`:1230-1233`).
- The UI names **no Airflow role** (Viewer, TriageClear or user) and does not warn that the write role is broader than
  the agent uses. That information is only in the README and `docs/airflow_compat.md`.

### (c) Responsibility table

| Responsibility | Today (code) | Multi-user / outside customer |
|---|---|---|
| Supply read credentials | Any ENGINEER of the agent, on Connect Airflow | **Assumed:** the customer's engineer. Not defined whether they must own the Airflow account. |
| Create the Airflow read and write users | Outside the agent; the kit uses `demo/live_test/setup_users.sh` | **Undefined:** presumably the customer's Airflow admin; no checklist in the UI. |
| Supply write credentials | HUMAN ADMIN of the agent | **Undefined:** an agent ADMIN is the operator's role, so the operator would hold the customer's write credential. |
| Turn healing on (per pipeline) | HUMAN ADMIN of the agent | **Undefined:** the customer cannot do it without being an agent ADMIN, and agent ADMIN is global, across every customer. |
| Turn healing on globally, LIVE mode, DEMO_MODE off, `AIRFLOW_WRITE_*` env | Whoever runs the server (env plus restart) | **Operator only.** One switch for all customers. |
| Set approvers | HUMAN ADMIN; approver ids typed by hand | **Undefined:** principal ids are not listed anywhere in the UI. |
| Approve each plan | A listed APPROVER, or any ADMIN as break-glass (SPEC L5) | **Risk:** the operator's ADMIN can approve a clear in a customer's Airflow. |
| Accountable if a clear goes wrong | Not stated (not found) | **Undefined.** The README says clearing cannot be undone (SPEC L2 rollback text), but names no owner. |
| Rotate credentials | Not stated for read. For write, "rotate them" (`docs/airflow_compat.md:97`) with no actor. | **Undefined.** Rotating a typed read token means a new connection; an `env:` token means a server restart. |
| Watch Airflow's audit log for misuse of the write user | `docs/airflow_compat.md:98` advises it, no actor named | **Undefined:** the customer's Airflow admin is the only one who can. |
| Revoke access (offboarding) | `disable-principal` on the server CLI; no "delete connection" route (not found) | **Undefined.** A departing customer's connection and sealed credentials stay. |

### (d) Untested

- Airflow 3 connections created from the UI: impossible today.
- Token expiry and renewal during a session.
- Deleting or rotating a connection: no route exists.
- What Airflow's own audit log records for the clear: observed only in the live runs, not asserted by a test.
- The FAB-on-3.x per-DAG write role: "not verified" (`docs/airflow_compat.md:95`).

### (e) Recommended changes (not made)

1. Write a **responsibility model** into SPEC or the README before any outside test. The customer owns the Airflow
   accounts and supplies and rotates both credentials. The customer's own approvers approve. Settle explicitly whether
   the operator's ADMIN may break-glass-approve in a customer's Airflow.
2. Put a short **permissions panel** on Connect Airflow: the role for each version, and the warning that the write role
   is broader than the agent uses.
3. **Test read credentials when the connection is saved** (one GET of `/version` through the read client), so a wrong
   password fails at Connect, not later.
4. Add **update and delete** for a connection's credentials, so rotation does not need a new connection or a restart.
5. Add an API-version choice (Airflow 2 or 3) to the UI's connect form.
6. Consider adding the incident id and plan hash to Airflow's own record, if a field exists that the clear endpoint
   accepts. Needs a spec decision and a check against both OpenAPI versions. Not found today.

---

## Q3. Can a new user follow the process through the tabs efficiently the first time?

### (a) Direct answer

Getting to a first diagnosis is reasonably short: **4 screens and 4 button presses** after signing in, if they have a
reachable URL and a Viewer account. Getting to a first *fix* is not something a newcomer can do alone. It needs a
server operator (LIVE, `HEALING_ENABLED` and `AIRFLOW_WRITE_*` env, then a restart), an agent ADMIN (write credentials,
the healing switch, approver ids), DAG changes (the `[triage]` marker) or an owner declaration, then **Diagnose again**,
and an automatable failure type with cause-cleared evidence. That is at least 6 screens and about 12 actions across
three people. The healing-off state is explained on the card, but several labels and pages assume knowledge of the
SPEC.

### (b) Walk-through, sidebar order (`frontend/streamlit_app.py:27-28`)

| # | Page | What it asks for or shows | Needed for a first diagnosis? |
|---|---|---|---|
| 0 | Sign in (token auth only) | Principal id and password, or an API token (`:382-420`) | Yes. The account must already exist (server CLI). |
| 1 | Overview | Counts and attention items. With no data: "No incidents yet: Use Run Triage, or send a failure to POST /webhooks/failure." | No. The empty state points at the wrong path (see the stuck points below). |
| 2 | Connect Airflow | Name, Airflow URL, web address, environment, read username and password or token. Then **Import pipelines**: 4 questions per task. Then the ADMIN-only write card and web-address card (`:1119-1259`). | **Yes** |
| 3 | Failed Runs | Connection picker, then "Diagnose <task>" per failed task (`:1283-1360`) | **Yes** |
| 4 | Pipelines | Registrations, declarations, "Open healing settings" (ADMIN) | No |
| 5 | Register Pipeline | A raw form: healing toggle, allowed actions, **approver ids typed by hand**, **task policies as JSON**, **upstream dependencies as JSON**, declarations (`:843-936`) | Only for healing |
| 6 | Run Triage | **A raw JSON failure payload**, prefilled with the demo hero's `sales_etl` template (`:939-1010`) | No (the older manual path) |
| 7 | Incident Details | Solution card, tracker, remediation panel, Accept & fix, Diagnose again | **Yes**: the diagnosis is shown here |
| 8 | Approvals Queue | Pending plans | Only for approvers |
| 9 | Evidence Explorer | Evidence by group | No |
| 10 | Audit Log | The hash chain | No |
| 11 | Reports | One row per incident | No |
| 12 | Diagnosis Quality | Engineer-feedback accuracy | No |
| 13 | Settings | Modes, limits, password change, HALT | No |

**What the user must already have**
- An account on the agent, created by the operator on the server.
- An Airflow URL the agent can reach:
  - public;
  - or private and listed in `AIRFLOW_ALLOWED_HOSTS` by the operator;
  - and never `localhost` outside DEMO_MODE.
- Airflow 2 with the stable REST API and basic auth enabled. Airflow 3 is impossible from the UI (Q2).
- A read account with the Viewer role.
- `SECRETS_ENCRYPTION_KEY` set on the server, or typed credentials are refused with "set SECRETS_ENCRYPTION_KEY to
  store credentials, or use an env:VARIABLE_NAME reference" (`security/secret_store.py:77-78`). An outsider cannot
  create a server env var, so without the key they cannot connect at all.
- Answers to the four questions per task (writes, safe to run twice, what it remembers, two runs at once). "Don't know"
  is the default for every one (`frontend/streamlit_app.py:1214`) and is accepted.

**Steps to the first diagnosis** (token auth, healing off)

1. Sign in (1 press).
2. Connect Airflow: fill in about 5 fields, then **Connect** (1 press). On success: "Connected <name> (<conn-id>).
   Now import its DAGs below."
3. Same page: expand the DAG and leave the answers on "Don't know" (or answer them), then **Register this pipeline**
   (1 press). On success: "Registered <dag> (healing off). Its failures now show on Failed Runs. … a HUMAN ADMIN must
   turn healing on in Register Pipeline …", with a "Set up healing" button.
4. Failed Runs: **Diagnose <task>** (1 press). The app moves to Incident Details and the Solution card appears.

That is 3 screens after sign-in (4 including it) and 4 presses. Pressing **Test** after step 2 is optional but strongly
advisable, because Connect does not check credentials.

**Steps to the first fix accepted**

| By | Step |
|---|---|
| Operator | Set `DEMO_MODE=false`, `AUTH_PROVIDER=token`, `HEALING_ENABLED=true`, `HEALING_EXECUTION_MODE=LIVE`, `AIRFLOW_WRITE_*` and `SECRETS_ENCRYPTION_KEY`, then restart (`core/config.py:216-227`). |
| Customer's Airflow admin | Create a write user with a clear-capable role. |
| Agent ADMIN | Connect Airflow: save write access (the LIVE dry-run check runs). |
| Agent ADMIN | Register Pipeline: healing on, allowed actions, approver ids, and correct task policy JSON. Onboarding "Don't know" gives `idempotent: null` and rerun safety UNKNOWN. |
| DAG owner | Add `dag_helpers/triage_marker.py` calls to the task, or (overwrite/upsert/full_refresh/snapshot tasks with no state) make an owner idempotency declaration on Register Pipeline. Without one of these, the target write is UNKNOWN, so the plan is BLOCKED (`README.md`, Limitations, "Target-write safety"). |
| Engineer | Incident Details: **Diagnose again**. The old plan was diagnosed with healing off and stays blocked (I22). |
| Approver | **Accept & fix**, then tick every condition, then **Approve this exact plan and fix**. |

Even then, a plan exists only for automatable categories with cause-cleared evidence (SPEC L1). Schema, config,
permission, code, OOM and similar failures always stay MANUAL_FIX_REQUIRED, so their first "fix" goes through
**I applied the fix**, a test run in Airflow, then **Re-check**.

**Messages for likely mistakes** (exact text from code)

| Mistake | Where it shows | Message |
|---|---|---|
| Wrong or unresolvable host | Connect | "API refused (422): URL refused: cannot resolve host '<host>'" (`security/url_safety.py:36`, `frontend/api_client.py:31`) |
| `http://localhost:8080` outside DEMO_MODE | Connect | "… URL refused: 'localhost' resolves to loopback; allowed only in DEMO_MODE for a host listed in AIRFLOW_ALLOWED_HOSTS" (`url_safety.py:83-84`) |
| Private IP or host | Connect | "… resolves to a private or internal address; add the host to AIRFLOW_ALLOWED_HOSTS to allow it" (`url_safety.py:87-88`). The user cannot act on this: it is a server setting. |
| Metadata or link-local address | Connect | "… resolves to a link-local or cloud-metadata address; always refused" (`url_safety.py:77`) |
| Wrong password (401) | **Connect succeeds.** Test shows "Connection test failed: AirflowAuthError: Airflow refused read credentials (401) for /version". The import card shows "API refused (502): Airflow could not be read: Airflow refused read credentials (401) for /dags". | `adapters/airflow/client.py:181-182`, `api/connections.py:193`, `api/routes.py:1013` |
| REST API disabled, or wrong base path | Test / import | "AirflowNotFoundError: not found: /version" (`client.py:183-184`). It does not say "the REST API looks disabled" or "check the base path". |
| Airflow 3 entered from the UI (sent as v1) | Test / import | Expected to be a 404 "not found: /version" (Airflow 3 has no `/api/v1`), with no hint about the version. Inferred from the code path; not run. |
| Unsupported `api_version` (API only) | Connect | "API version '<x>' is not supported (supported: ('v1', 'v2'))" (`api/connections.py:137-138`) |
| No encryption key on the server | Connect | "… set SECRETS_ENCRYPTION_KEY to store credentials, or use an env:VARIABLE_NAME reference" |
| Pipeline with no failed runs | Failed Runs | "No failed runs: Every registered pipeline's recent runs look fine. Only registered pipelines are shown (import more on Connect Airflow)." (`frontend/streamlit_app.py:1319-1320`) |
| DAG not visible to the read account, or more than 100 DAGs | Import | It is not listed. Only the first 100 active DAGs are read (`adapters/airflow/adapter.py:296-305`, `client.py:46`), and ids that fail the pattern are skipped silently. No message. |
| Healing off | Solution card | "Accept & fix is unavailable: HEALING_ENABLED is false; healing is off for pipeline <id>." Then, for an ADMIN, "You can change the pipeline's healing settings in Register Pipeline. Saved changes do not apply to this plan: after saving, come back to this incident and use Diagnose again …" with a **Set up healing** button. A non-admin sees "Ask an admin …". The button is disabled. (`frontend/streamlit_app.py:1539-1557`, `actions/approval/service.py:126-138`) |
| Not an approver | Solution card | The button becomes **Request approval**, with "You are not an approver for this pipeline." (`:1558-1564`) |
| DRY_RUN | Accept dialog | "DRY_RUN: the agent will only record what it would have cleared. Nothing in Airflow changes." The tracker shows "DRY RUN: nothing was sent to Airflow". |

### (c) Gaps and risks

| # | Sev | Gap |
|---|---|---|
| 3.1 | **P1** | **Connect saves credentials without testing them.** A wrong password surfaces later as a 502 on the import card. |
| 3.2 | **P1** | **No Airflow 3 from the UI** (hard-coded `v1`), and a 404 does not point at the version. |
| 3.3 | **P1** | **The first fix is not reachable by a newcomer:** operator env plus restart, an agent ADMIN, a DAG marker or declaration, and Diagnose again. Nothing in the UI lays out this checklist in one place. A new user will reasonably expect Accept & fix to work after "Set up healing". |
| 3.4 | **P1** | **"Don't know" is the default for all four questions**, which makes every task's rerun safety UNKNOWN. Correct and safe, but a newcomer who clicks Register straight away gets BLOCKED or MANUAL on everything and may not understand why. |
| 3.5 | **P1** | **Register Pipeline needs JSON** for task policies and upstream dependencies, and **approver ids typed by hand**. No list of valid principal ids exists in the UI. |
| 3.6 | P1 | **Stuck points:** "add the host to AIRFLOW_ALLOWED_HOSTS" and "set SECRETS_ENCRYPTION_KEY" are server actions the user cannot take, and the message does not say "ask your operator". |
| 3.7 | P2 | The **Overview empty state** points to "Run Triage, or … POST /webhooks/failure". **Run Triage** asks for a raw JSON payload prefilled with the demo hero (`sales_etl`). A newcomer should be sent to Connect Airflow, then Failed Runs. |
| 3.8 | P2 | Large Airflows: only the first 100 DAGs, one tasks GET per DAG, repeated on every rerun of Connect Airflow (`api/routes.py:1009-1016`). This is slow on a real Airflow, with silent omission past 100. |
| 3.9 | P2 | **Stale dialog text.** The Accept dialog's healing-off branch says "Your approval will be recorded, but the plan will be blocked" (`frontend/streamlit_app.py:1389-1390`). SPEC L5 now refuses the approval and records nothing, and the button that opens the dialog is disabled in that state, so the text is unreachable but wrong. The Dockerfile comment "the UI's Evaluation page writes latest.json there" (`Dockerfile:28`) is stale since `72cd968`. |
| 3.10 | P2 | **Jargon** with no plain-language gloss where it appears: AUTOMATABLE / MANUAL_FIX_REQUIRED / NO_ACTION_REQUIRED, rerun safety SAFE_WITH_CONDITIONS / UNKNOWN, remediation confidence versus root-cause confidence, "cause-cleared evidence", DIRECT/INFERRED basis, DRY_RUN, LIVE, `HEALING_ENABLED`, "HUMAN ADMIN", principal, SUPERSEDED, "plan hash", `[triage]` marker, `before_first_write()`, idempotency declaration, check task, "upstream_failed", "state mechanism", "task_policies JSON". |
| 3.11 | P2 | **Misreadable state.** "Healing off" and "DRY_RUN" both mean nothing changes in Airflow, through different mechanisms. An incident that ended by a dry run is labelled "dry run complete", but a newcomer may read RESOLVED-style progress as "fixed". The verification caveat is shown only once healthy. |
| 3.12 | P2 | **Sessions are lost on browser refresh** (the token lives only in Streamlit session state). |

### (d) Untested

- No end-to-end test of a newcomer's path with token auth, typed credentials and a real (or recorded) Airflow 2.
  The UI tests use the demo principal and FAKE AIRFLOW.
- Connect with a wrong password, or with the REST API disabled.
- Airflow 3 from the UI.
- More than 100 DAGs.
- Message wording for an unreachable private host.
- No usability test with a person who has not seen the SPEC. Nothing found.

### (e) Recommended changes (not made)

1. Test the read credentials on Connect (Q2 e3), and translate 401/403/404 into plain causes: "wrong user or password",
   "this user may not read DAGs (needs Viewer)", "the REST API is not enabled or the URL is wrong", "this looks like
   Airflow 3: choose Airflow 3".
2. Add a **"Before you start" checklist** on Connect Airflow covering URL reachability, the API enabled, a Viewer
   account, and for healing the operator steps, the write role, the marker or declaration and the approvers. Have the
   server-setting errors say "ask the person who runs this agent".
3. Make Overview and Run Triage empty states point to Connect Airflow, then Failed Runs. Move Run Triage under an
   "Advanced: paste a failure" label.
4. Replace the policy JSON with the same four questions used at import, and replace approver ids with a picker of
   HUMAN principals that hold APPROVER. Both are UI-only changes; the API checks stay.
5. Add one-line glossary tooltips for class, rerun safety, the two confidences, DRY_RUN and LIVE.
6. Page DAG listing, and cache it per connection for a short time.
7. Fix the stale Accept-dialog sentence and the Dockerfile comment.

---

## The 5 changes that would most improve outside-user experience and safety

1. **Limit `env:` references to an allowlist and refuse server secrets** (Q1 1.2, P0). This closes a credential leak to
   any ENGINEER. It is small, so do it tests first, in its own safety commit.
2. **Refuse importing a dag_id owned by another connection** (Q1 1.3, P0). This stops one import silently re-pointing
   another Airflow's pipeline. It bites even a single team with staging and production.
3. **Decide and state tenancy:** single-team only for now (documented, with outsiders on separate deployments), or
   build owner/team scoping (Q1 1.1, P0). Write the responsibility model (Q2) at the same time: who owns write
   credentials, who approves, and whether the operator's ADMIN may break-glass.
4. **Make Connect fail fast and speak plainly:** test the credentials on save, choose the Airflow version, translate
   401/403/404 and the server-only errors (Q3 3.1, 3.2, 3.6).
5. **A first-run checklist and plain-language onboarding:** one panel listing what is needed for diagnosis and,
   separately, for healing; empty states that point to Connect Airflow, then Failed Runs; the four questions instead of
   JSON on Register Pipeline; an approver picker (Q3 3.3-3.5, 3.7).

Close behind: turn off `/docs` outside DEMO_MODE, document TLS and a reverse proxy, record LLM-egress consent per
connection.

## What a clean new-user test plan would need (not started)

**Environment**
- A fresh agent deployment, for example a new compose project with a new volume. Run it with `DEMO_MODE=false`,
  `AUTH_PROVIDER=token`, `HEALING_ENABLED=false`, `DRY_RUN` and a MOCK LLM (both keys empty, `ALLOW_LIVE_LLM` unset;
  `llm_mode=MOCK` checked before and after). Set a freshly generated `SECRETS_ENCRYPTION_KEY`, and bind to 127.0.0.1
  only.
- A separate local throwaway Airflow 2.10.5 that the tester treats as "theirs", on its own Docker network.
  `AIRFLOW_ALLOWED_HOSTS` names only that host. Optionally run a second pass on Airflow 3.3.2 through the API, since
  the UI can't.
- Later, a second phase in LIVE on the same throwaway Airflow, to exercise the healing checklist.

**Accounts**
- Agent: one ENGINEER (the newcomer), one APPROVER, one ADMIN (the operator), and for the isolation check a second
  ENGINEER as a different "customer". Create them with the CLI, using passwords of at least 12 characters, never
  committed.
- Airflow: a Viewer read user, and later a write user with the narrowest clear role. Use fresh, random, throwaway
  passwords, handed to the tester through `env:` references or typed in, never written to files in the repo.

**Data**
- Fresh DAGs not seen before: not the ETL kit's DAGs, or at least renamed. Include:
  - one transient network failure with the `[triage]` marker, the automatable path;
  - one schema or config failure, the manual path;
  - one DAG with more than 100 DAGs in the instance, or a note that this is out of scope;
  - one DAG id present in two connections, to show the namespace problem;
  - one DAG with no failures.

**Script**
- A tester who has not seen the SPEC follows only what is on screen. Record each step, time it, note every message seen
  verbatim, and note each place they had to ask.
- Deliberate mistakes: wrong password, wrong path, a private host not allowlisted, `localhost`, and Airflow 3 as v1.

**Isolation checks**
- Read only. From the second ENGINEER, confirm and record what they can see of the first's connections, pipelines and
  incidents. Today all of it is expected to be visible.

**Evidence handling**
- No screenshots committed. Check any captured image for credentials, URLs and hostnames before sharing.
