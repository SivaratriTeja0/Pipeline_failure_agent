# Phase 7 audit report

Read-only audit of the repository at tag `phase7-green` (commit `14a922a`), 2026-10-12.
No code was changed during the audit. Gate 1 decisions were received; every finding's status below is final (fixed / documented / rejected, with reasons). Results: section 6; runtime checks: docs/run_verification.md.

## 0. Baseline (Step 0)

| Item | Result |
|---|---|
| `git status --short` before work | clean. Phase 7 was already committed as `14a922a` (the brief said it was uncommitted; that is out of date) |
| LLM keys in the shell running tests | `ANTHROPIC_API_KEY` and `OPENAI_API_KEY` empty. `.env` sets `OPENAI_API_KEY`, but `tests/conftest.py` blanks both keys before any `load_dotenv()` can run (see A-05 for one gap) |
| `python -m pytest -q` | **1,076 collected: 1,074 passed, 2 skipped, 0 failed**. Run twice, identical (no flaky tests observed) |
| The 2 skips | `tests/integration/test_database_portability.py:77` and `:96`, which need `TEST_POSTGRES_URL` |
| Tag | `phase7-green` → `14a922a` (local tag only; nothing pushed) |
| `.env`, `*.db`, `evaluation/results/live_*` | ignored and untracked; never committed (checked the whole history) |
| Environment repair done during Step 0 | 217 stale `__pycache__/*.pyc` files (gitignored) were deleted. They had been copied from the OneDrive folder and embedded the old path, so pytest reported skip locations under OneDrive |

Not run: **mypy / pyright / ruff** (not installed, and the repo has no configuration for them) and **pip-audit** (needs PyPI access, which the ground rules forbid). Installing them would need network access.

## 1. Root cause of "API refused (404): Not Found" (Connect Airflow, Failed Runs)

**Root cause: the API process answering on `TRIAGE_API_URL` (default `http://localhost:8000`) was running pre-Phase-7 code.** That build had every older route but not `/airflow-connections`, so FastAPI returned its default unmatched-route response, `{"detail": "Not Found"}` with status 404. Both pages call `GET /airflow-connections` first.

Evidence:

1. Every path the UI calls (`frontend/streamlit_app.py`, 31 distinct paths) exists in the current `api/routes.py`. There is no code-level mismatch.
2. Neither Phase 7 connection route can produce a bare `Not Found`. An unreachable or 404 Airflow gives **502** "Airflow could not be read: …" (`api/routes.py:715-722`). On Failed Runs, upstream errors are collected into `errors[]` and rendered as warnings (`api/connections.py:233-236`). An unknown connection id gives 404 with `unknown connection <id>`.
3. Reproduced: the Phase 6 commit `267a5e8` exported with `git archive` and run on `127.0.0.1:8765` (temp DB, mock LLM) gave `GET /airflow-connections` → **`{"detail":"Not Found"} [404]`** and `GET /pipelines` → 200. That matches the screens exactly: older pages work, the two Phase 7 pages 404.
4. Why it went unnoticed: `/health` reports no build or version (and `FastAPI(version="0.5.0")` at `api/routes.py:171` is stale), so the UI cannot tell an old API from a new one. The UI prints the raw detail (`frontend/streamlit_app.py:56`, `:1009`).
5. Contributing environment defect: the virtual environment was **moved, not rebuilt**. `.venv/pyvenv.cfg` records creation under the OneDrive path, and `.venv/Scripts/uvicorn.exe` / `streamlit.exe` still point at the OneDrive Python, which no longer exists (that folder now holds only `.env.example`). Starting a new API with `uvicorn ...` after the move would fail, while an API started earlier could keep serving old code. `python -m uvicorn` / `python -m streamlit` work.

Unverifiable now: nothing was listening on 8000 when the audit started, so the exact stale process cannot be identified. No triage Docker image has ever been built on this machine, which rules out a stale container.

## 2. Findings

Severity: **P0** critical, **P1** important, **P2** minor. Safety-critical paths (per the brief) are marked **[SC]**; fixes there are shown as a diff and get their own commit.

| ID | Sev | file:line | What is wrong | Evidence | Proposed fix | Status |
|---|---|---|---|---|---|---|
| A-01 | P1 | `frontend/streamlit_app.py:56,1009`; `api/routes.py:171,300-305` | 404 root cause (section 1): a stale API serves the UI and nothing detects it; the UI shows a bare "Not Found" | Phase 6 reproduction above | `/health` reports the API version (bump `0.5.0` → `0.7.0`); the UI turns a 404 whose detail is exactly `Not Found` into "The API at <url> has no route <path>: it is probably running older code; restart it". Test for both. Recreate `.venv` (needs PyPI, see Q1) or document `python -m uvicorn` / `python -m streamlit` | **fixed** (/health reports api_version 0.7.0; UI warns on a version mismatch and explains a missing route; README uses python -m uvicorn/streamlit; tests/unit/test_api_client_stale_api.py. venv launchers: see Step 3) |
| A-02 | P1 | `core/safety/facts.py:57-68` **[SC]**, `adapters/airflow/adapter.py:297-309`, `core/evidence/log_extraction.py:87-103` | Rerun-safety markers (`[triage] target_write=… failure_stage=…`) are parsed from the **lossy log excerpt**, which keeps only lines within 5 of an error line and truncates from the head. A later, more severe marker can be dropped while an earlier one survives. `parse_markers` keeps the last value per item, but `extract_safety_facts` keeps the first item's | Scratch reproduction: full log → `committed / post_write`; excerpt → `none_confirmed / pre_write`. For an idempotent task that turns R2 SAFE_WITH_CONDITIONS into R12 SAFE, which drops the approver-acknowledged condition and lets remediation confidence reach HIGH. It cannot make a non-idempotent or unknown-idempotency task executable (R13 UNKNOWN) | Extract markers from the full (bounded, tail-kept) log text and store them on the evidence item (e.g. `metadata["triage_markers"]`). Resolve conflicting `target_write` / `failure_stage` values to the **most conservative**, never first or last. Regression test with the reproduction log | **fixed** (markers from full log, most-conservative resolution; tests/unit/test_marker_resolution.py) |
| A-03 | P1 | `actions/executor/executor.py:153-165,177,200-201,212,112-116` **[SC]** | Rule 7 gap: store or audit failures after the approval lookup are not caught. `_life.move(...)` (POLICY_VALIDATING / REVALIDATING / EXECUTING), `is_halted()` on line 201, the expiry `_save`, and the audit writes inside `_block` can raise `StoreError`, which escapes `execute_approved` | `api/routes.py:530-536` only logs it. The plan stays **APPROVED / NOT_EXECUTED**, the incident is left mid-path, there is no BLOCKED and no audit event. Nothing is dispatched (write-ahead is the gate), so this is a fail-closed bookkeeping gap, not an unsafe execution | Wrap the pre-dispatch phases so any exception becomes `_block(...)` (BLOCKED + audit). Make `_block` itself tolerate an audit/store failure. Parameterized tests: StoreError injected at each step → BLOCKED, no mutating request | **fixed** (pre-dispatch phase wrapped; _block never raises; 22 fault-injection tests in tests/remediation/test_executor_fail_closed.py, 18 fail on the old code) |
| A-04 | P1 | `actions/executor/executor.py:104-122,222-224` **[SC]**; `database/repository.py:176-188` | `_block` after a refused compare-and-set saves the caller's **stale** plan copy unconditionally (`save_plan` is an upsert). With two API processes on one database, the loser of a double submit can overwrite the winner's QUEUED/RUNNING/SUCCESS record with BLOCKED and `action_execution_id=None`, misreporting a dispatched plan as not executed. I6 (at most once) still holds | Reading of the code. In one process the global `RLock` serializes every call, so the bug needs more than one API process (Postgres is supported and nothing prevents a second worker; README line 918 lists multi-worker locking as roadmap) | When write-ahead returns None, record the refusal (audit) and return REFUSED without saving the stale copy. Make `_block` save only if the persisted row is still NOT_EXECUTED with no execution id (conditional update). Test: simulate a concurrent winner, assert its row is untouched | **fixed** (store.save_plan_if_unexecuted conditional update; executor, approval service and halt use it; CAS refusal no longer saves. Tests: tests/remediation/test_no_stale_overwrite.py, tests/integration/test_concurrent_double_submit.py, 14 of 16 unit tests fail on the old code) |
| A-05 | P1 | `tests/eval/test_demos.py:12-17` | Demo subprocesses get an env of only `PATH`, `SYSTEMROOT` and `PYTHONPATH`, so the LLM keys are **not blanked**. `python -m evaluation.evaluator` then calls `load_dotenv()` and loads this machine's `OPENAI_API_KEY`. It stays MOCK only because `--live` is not passed. This defeats the `tests/conftest.py` guarantee | Code reading; `.env` sets `OPENAI_API_KEY` (name only checked) | Add `"ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": "", "LLM_PROVIDER": "auto"` to that env. Add an architecture test that every `subprocess` env in `tests/` blanks both keys | **fixed** (keys blanked in test_demos.py; guard tests/architecture/test_subprocess_env.py fails on the old file) |
| A-06 | P1 | `docker-compose.yml:14-15,25-26`; `demo/live_test/docker-compose.yml:17-18` | Ports are published on **all interfaces**. With `AUTH_PROVIDER=demo` identity is a plain `X-Demo-Principal` header, so anyone on the LAN can act as `demo-admin` (add Airflow connections, store write credentials, halt healing, approve DRY_RUN plans). The live-test Airflow (`standalone`, admin user) is exposed the same way | Compose file | Bind to `127.0.0.1:` (`"127.0.0.1:8000:8000"`, `"127.0.0.1:8501:8501"`, `"127.0.0.1:8080:8080"`); document in README | **fixed** (all published ports 127.0.0.1, incl. live_test; tests/architecture/test_docker_config.py) |
| A-07 | P1 | `docker-compose.yml:1-2,8-10` | The API container loads `.env` via `env_file`. On this machine that holds `OPENAI_API_KEY` and `OPENAI_MODEL`, so `docker compose up` silently switches to **live, billed OpenAI calls** and sends sanitized evidence off-box. The header comment says "MOCK LLM unless ANTHROPIC_API_KEY is set", which is wrong since an OpenAI key also enables it | Code reading (values not read) | Make MOCK the compose default: `LLM_PROVIDER` handling stays, but compose sets `ANTHROPIC_API_KEY: ""` / `OPENAI_API_KEY: ""` unless a dedicated `.env.compose` (or a `live-llm` profile) is used. Fix the comment | **fixed** (API no longer loads .env; opt-in .env.compose; stack is MOCK/DEMO/DRY_RUN by default; README updated) |
| A-08 | P2 | `core/models/base.py:10-16` | Identifier patterns end in `$`. With `re.match` (`adapters/airflow/client.py:81`, `actions/policy/engine.py:145-146`, `actions/airflow_actions.py:146`), `"sales_etl\n"` passes. Pydantic patterns reject it, so it cannot enter a persisted plan; in URLs it would be percent-encoded | `PIPELINE_ID_RE.match('sales_etl\n')` → True; `PlanTarget(dag_id='sales_etl\n')` → ValidationError | Use `\Z` (or `fullmatch`) in the three patterns. Test with trailing newline | **fixed** (Python *_RE compiled with \Z, Pydantic patterns unchanged; same for evidence ids; tests/unit/test_identifier_anchors.py) |
| A-09 | P2 | `core/models/remediation.py:82` **[SC]** | `PlanParameters.include_downstream: bool` while the siblings are `Literal[False]`. Harmless today: policy refuses True (`engine.py:152`) and the Airflow body pins False | Code | `Literal[False]` + test | **fixed** (Literal[False]; the C9 hash test now mutates parameters via dry_run=False, plus a test that expansion flags are rejected) |
| A-10 | P2 | `api/routes.py:313-320` | `/auth/login` (unauthenticated) runs scrypt **inside the global `c.lock`**, so a login flood stalls approvals and executions. Lockout is per principal only, so anyone can lock an approver out for 15 minutes; there is no per-client rate limit | Code | Verify the password outside the lock (only the credential update needs it) and add a per-client sliding-window limit (the `RateLimiter` already exists in `api/connections.py`). Tests | **fixed** (scrypt outside every lock; failure counter updated atomically under PasswordLogin's own lock; per-client LOGIN_ATTEMPTS_PER_MINUTE (default 10) -> 429; tests/security/test_login_contention.py, all 3 fail on the old code: the old counter also lost parallel failures) |
| A-11 | P2 | `api/routes.py:530-536` | The global lock is held through verification polling (up to 2 × `VERIFY_TIMEOUT_SECONDS` = 20 min by default). In LIVE, every other state-changing call (including reject/cancel/halt) waits | Code | Document for now (single-process V1). Releasing the lock during polling needs care around I6; defer unless asked | **documented** (README Limitations: lock held during LIVE verification; deferred, needs care around I6) |
| A-12 | P2 | `api/routes.py:382` | `/settings` returns `"auth_provider_ok": True` hard-coded, so the Settings page can never show the auth provider as UNAVAILABLE (Part P asks for its status) | Code | Probe the provider (e.g. `auth.lookup` of a non-existent id, catching `AuthProviderUnavailableError`). Test | **fixed** (/settings probes auth.lookup; tests/integration/test_settings_auth_status.py) |
| A-13 | P2 | `agent/triage_agent.py:409-412` | Rerun safety is always evaluated with `state=None`, so `get_state` evidence never reaches the engine. A task declaring a concrete mechanism can never get SAFE via R12 (always R9 UNKNOWN). Conservative and safe, but stricter than Part F | Code | Document as a V1 limitation (no change to safety logic without a decision) | **documented** (README Limitations: state evidence not yet fed to rerun safety; conservative) |
| A-14 | P2 | `api/poller.py:50-61` | An exception from `handle_failure` for one pipeline aborts the whole sweep (only the connection lookup and read are guarded) | Code | Guard each failure; log and continue. Test | **fixed** (each triage guarded; error recorded in the sweep outcome; retried next sweep; test in tests/unit/test_phase5_units.py) |
| A-15 | P2 | `api/webhooks.py:33-45` | No timestamp/nonce: a captured signed body can be replayed (incident dedup limits the effect) | Code | Document; optional timestamp header later (feature, so not now) | **documented** (README Limitations: webhook replay; a timestamp header would be a new feature) |
| A-16 | P2 | `Dockerfile:13-24` | `.streamlit/config.toml` is not copied, so the container UI loses the theme and `toolbarMode=viewer` | Dockerfile | `COPY .streamlit ./.streamlit` | **fixed** (COPY .streamlit/config.toml; secrets.toml excluded; test in tests/architecture/test_docker_config.py) |
| A-17 | P2 | `.gitattributes:2`; `.dockerignore` | `.gitattributes` lacks `* text=auto` (the brief asks for it; `*.sh text eol=lf` is present and `setup_users.sh` is LF in index and tree). `.dockerignore` does not exclude `.git`, `docs`, `.streamlit/secrets.toml`, `*.md` | Files | Add `* text=auto` (no renormalization surprises: the index is already LF). Extend `.dockerignore` | **fixed** (* text=auto + *.png binary in .gitattributes (renormalization changed nothing); .dockerignore extended in 447e0ad; test in tests/architecture/test_docker_config.py) |
| A-18 | P2 | git index | Tracked names are lowercase `claude.md`, `readme.md`, `spec.md`; the disk names are uppercase (`core.ignorecase=true` hides it). On a Linux checkout `CLAUDE.md`'s `@SPEC.md` import resolves to nothing | `git ls-files` | `git mv -f readme.md README.md` (and the other two). Rename only, no history rewrite | **fixed** (git mv to README.md / SPEC.md / CLAUDE.md; the lowercase index entries had also made `git add README.md` silently skip README changes) |
| A-19 | P2 | `requirements.txt` | Ranges only, no lock file; `pytest` is a runtime requirement, so it ships in the Docker image. No duplicates; every package is used; `cryptography` present. pip-audit not run | File | Split `requirements-dev.txt` (pytest); optional constraints file. Defer locking unless asked | **documented** (README Limitations: ranges, pytest in image, pip-audit not run; no lock file added) |
| A-20 | P2 | `database/repository.py:93` | Schema is `create_all` only: new tables appear, but changed columns are never migrated on an existing database | Code | Document (README already lists migrations as roadmap) | **already documented** (README Limitations, Single process bullet: no migrations framework) |
| A-21 | P2 | README | Claims needing correction: `pytest` "about 2-3 minutes" (5+ minutes here); `AIRFLOW_READ_TOKEN` / `AIRFLOW_WRITE_TOKEN` are read (`api/container.py:187`, `actions/airflow_actions.py:80`) but undocumented; compose comment (A-07) | Measured; grep | Update README | **fixed** (test duration corrected to 5-7 minutes. The token-variable part is **rejected**: AIRFLOW_*_TOKEN are documented in the README env table rows `AIRFLOW_READ_USERNAME/PASSWORD/TOKEN`; my grep missed them) |
| A-22 | P2 | tests | Four tests have no explicit assert ("does not raise" tests, still meaningful): `tests/contract/test_airflow_contract.py:55`, `tests/unit/test_config.py:28`, `tests/unit/test_models.py:50`, `tests/unit/test_phase5_units.py:49`. `tests/integration/test_servers_start.py:22` has a small free-port race | AST scan | Add explicit asserts on the returned objects. Leave the port helper | **fixed** (explicit assertions added to the four tests; free-port helper left as is, the race is negligible) |
| A-23 | P2 | `tests/integration/test_database_portability.py:61` | Postgres compare-and-set / unique-key tests have never run here (2 skips). The code uses a conditional UPDATE + rowcount and a UNIQUE `idempotency_key` (`database/models.py:98`), which is correct for both dialects in principle | Skip reason | Run them against a throwaway `postgres:16` container on `127.0.0.1` (the image is already local; see Q3) | **fixed** (ran against throwaway postgres:16 on 127.0.0.1:55432: both former skips + 5 concurrent double-submit rounds pass, 15/15) |
| A-24 | P2 | `docker-compose.yml` | No FAKE AIRFLOW compose service: the fake runs in-process (`http://fake-airflow` maps to it, `api/connections.py:96-98`), so the demo works without one | Code | Only add a `demo`-profile service if wanted (Q2); it would need `AIRFLOW_ALLOWED_HOSTS` for the SSRF guard | **fixed** (fake-airflow service under the demo profile on 127.0.0.1:8081; AIRFLOW_ALLOWED_HOSTS=fake-airflow only; in-process fake kept for tests) |
| A-25 | P2 | `demo/fake_airflow/app.py:67` | Found in Step 3: `GET /_fake/requests` returned 500 once any request had a JSON body (route annotated `list[dict[str, str]]`, bodies are dicts), so the request log could not be read from outside the process | Container log: ResponseValidationError on `/_fake/requests` | Annotate as `list[dict[str, Any]]`; test over HTTP | **fixed** (tests/integration/test_fake_airflow_request_log.py fails on the old code) |
| A-26 | P2 | `Dockerfile:28` | Found during the demo walkthrough: the Evaluation page in Docker always showed "No evaluation results yet". `evaluation/results` is excluded by `.dockerignore` and `/app` is root-owned, so the non-root `triage` user could not create it (`PermissionError` on `evaluation/results`) | `docker exec` as uid 10001: `python -m evaluation.evaluator` -> PermissionError | Create `/app/evaluation/results` owned by `triage` in the image | **fixed** (tests/architecture/test_docker_config.py::test_non_root_user_can_write_evaluation_results; evaluator in the rebuilt `ui` container: exit 0, 29 passed) |

### Verified as conforming (no finding)

- **Exactly two actions.** `ActionType` has two members; `ACTION_REGISTRY` is frozen; registering `requires_approval=False` raises. The only mutating HTTP shape is `POST /api/v1/dags/{dag_id}/clearTaskInstances`, enforced by a request hook (`actions/airflow_actions.py:115-117`). No trigger, pause, mark-success or Variable/Connection/Pool writes anywhere (grep and architecture tests).
- **The LLM chooses nothing executable.** Strict `extra="forbid"` schemas; the planner can only write text or lower to manual; selection, scope, target, task list and risk come from `core/remediation/selector.py` / `plan_builder.py`.
- **Plan hash.** Recomputed on every validation (`core/models/remediation.py:216`), recomputed by the approval service (`service.py:221`), the policy engine, the revalidator and the executor (`executor.py:169-174`) and the write-ahead (`store.py:206`, `repository.py:239`); the client hash is used only for 409.
- **Read client GET-only.** `_get` is the only HTTP call plus a non-GET refusal hook (`adapters/airflow/client.py:75-77,122-142`). `AirflowActionClient` is built only by `actions/airflow_actions.build_airflow_executor`.
- **Import boundaries.** `agent/` and `tools/` never import `actions/`; `core/` imports no adapters or SDKs (architecture tests green).
- **Auth.** `DemoAuthProvider` raises under LIVE or `DEMO_MODE=false` (`security/auth.py:132-136`); identity keys in approve/reject bodies are stripped and audited as suspicious (`service.py:151-158`); SERVICE principals are refused (`service.py:128-133`); the revalidator re-checks that the approver still holds the role.
- **Rule 7 elsewhere.** The revalidator wraps everything (`revalidator.py:72-76`); auth backend failures raise `AuthProviderUnavailableError`; dispatch exceptions become UNCERTAIN and are never resent; startup reconciles QUEUED/RUNNING/UNCERTAIN without re-dispatch.
- **SSRF** (`security/url_safety.py`, `adapters/airflow/safe_http.py`): scheme allowlist; no userinfo, query or fragment; metadata and link-local always refused; IPv4-mapped and NAT64 (`64:ff9b::`) refused; per-request re-resolution with address pinning; redirects off; response size cap.
- **Credentials.** Fernet sealing or `env:` references; never in responses (the connection view has no secret fields), audit payloads, notifications or prompts; request-validation errors never echo the body (`routes.py:179-184`).
- **Password login (extra)**: see section 3.
- **No secrets in git.** The only key-like strings in tracked files and history are documented placeholders in `tests/security/test_masking.py` / `test_end_to_end_security.py` (AWS `AKIAIOSFODNN7EXAMPLE`, the standard example JWT, a test RSA block).
- **Progress tracker.** "Healthy" requires `plan.executed` (LIVE dispatch confirmed) + VERIFIED + RESOLVED, so DRY_RUN can never show Healthy (`core/remediation/progress.py:125-127`).
- **Docker basics.** The image runs as non-root `triage` (uid 10001); `.env` is excluded by `.dockerignore` and never copied; the API has a health check; the UI reaches the API by service name (`http://api:8000`); the `.sh` script is LF.
- **Env vars.** Every name in `.env.example` is read by code. Names read by code but missing from `.env.example`: `EVAL_PRICE_INPUT_PER_MTOK`, `EVAL_PRICE_OUTPUT_PER_MTOK` (evaluation cost estimate), and `TRIAGE_WEBHOOK_URL`/`SECRET` (used by the Airflow-side callback, documented in `demo/airflow_callback`).
- **README claims verified through the green suite.** `tests/eval/test_demos.py` runs every documented demo command and asserts `29/29 scenarios behaved as expected` and the must-be-zero counts; `tests/remediation/test_invariants.py` maps I1–I18. Not verified separately: commands with `--live`, which were not run under the ground rules.

## 3. Review of the unreviewed extras

| Extra | What it does | Widens a trust boundary? | Tests |
|---|---|---|---|
| Password login (`security/auth.py:223-430`, `/auth/login`, `/auth/logout`, `/auth/password`, CLI `set-password`) | HUMAN token principals can also sign in with a password and get an 8-hour session bearer token (SHA-256 stored), accepted by `TokenAuthProvider`. scrypt (N=2^14) salted hashes, 12-char minimum, 5 failures lock 15 minutes, dummy-hash timing equalization, password change revokes sessions, SERVICE principals cannot have passwords. Only exists with `AUTH_PROVIDER=token` | **Yes, moderately.** It adds a second, memorized (phishable, guessable) credential that carries full roles, **including approve**. It stays within L5 (hashed bearer tokens in the DB; identity never from a non-login body; same role / approver / hash checks). Weak points: A-10 (lock held during scrypt, no per-client rate limit, targeted lockout) and no MFA. Recommendation: keep it, fix A-10, and document that approvers who need stronger assurance should use API tokens or a future OIDC provider | `tests/security/test_password_login.py`, `tests/integration/test_improvements_batch1.py`; adequate |
| `database/transfer.py` (CLI `copy-db`) | Copies every table verbatim into an **empty** target in one transaction, so hashes and the audit chain arrive unchanged; refuses to merge | No (local admin CLI; copies sealed credentials, which still need the same `SECRETS_ENCRYPTION_KEY`) | `test_database_portability.py`; the Postgres half is skipped (A-23) |
| `api/metrics.py` (`GET /metrics`) | Prometheus text: counts by state/class/status, audit event counts, chain validity, mean durations, feedback accuracy. No free text or ids | No (requires authentication, any role) | batch1 + auth matrix |
| `evaluation/feedback.py` (`/evaluation/feedback`, `/incidents/{id}/similar`) | Accuracy from engineer feedback split by `llm_mode`; similar past incidents as a reading aid | No: results are never fed to investigation, confidence or safety (only `api/routes.py` and the UI use them) | batch1 |
| `frontend/report_export.py` | Markdown postmortem from report JSON; evidence by id/description only; plans say NOT EXECUTED unless a LIVE dispatch was confirmed | No | batch1 |
| `tests/integration/test_improvements_batch1.py` | Tests for the above | n/a | n/a |

## 4. Gate 1: decisions needed

- **Q1 (network).** The ground rules forbid network calls other than localhost and Docker-internal ones, but Step 3's `docker compose up --build` must pull `python:3.12.7-slim` (not present locally) and `pip install` from PyPI. Recreating `.venv` to fix the moved launchers (A-01) also needs PyPI. May I make those two specific external calls (Docker Hub + PyPI, for the build/venv only)? If not, Step 3 can only run the host path with `python -m uvicorn` / `python -m streamlit`.
- **Q2.** A-24: add a FAKE AIRFLOW compose service under a `demo` profile, or keep the in-process fake (works today)?
- **Q3.** A-23: may I start a throwaway `postgres:16` container (image already local) bound to `127.0.0.1` with a generated password, run the 2 skipped tests, and remove it?
- **Q4.** Which findings to fix. Suggested: all P1 (A-01…A-07) plus the cheap P2s A-08, A-09, A-10, A-12, A-14, A-16, A-17, A-18, A-21, A-22. Document-only: A-11, A-13, A-15, A-19, A-20.
- **Q5 (run-mode interpretation).** The suite and `run_all` / the evaluator run LIVE-mode healing **against the in-process FAKE AIRFLOW only** (invariant and scenario tests). I treated "no LIVE healing" as "never configure the running app or any real Airflow for LIVE" and did not run any `--live` command. Confirm that reading.

## 5. Still unverified

Real Airflow behaviour (the 2.10.5 container was not used), real LLM diagnostic quality, PostgreSQL behaviour (A-23) and under concurrent load (A-04), type checking / lint / dependency vulnerabilities (tools unavailable offline), the Docker path (Step 3 not started).

## 6. Results (Steps 2 and 3)

### Test counts

| Point | Collected | Passed | Skipped | Failed |
|---|---|---|---|---|
| Baseline, tag `phase7-green` | 1,076 | 1,074 | 2 | 0 |
| Final (rebuilt venv) | 1,156 | 1,149 | 7 | 0 |

The count only went up (+75 tests). The 7 skips are PostgreSQL-only; with `TEST_POSTGRES_URL` set against a throwaway
`postgres:16` they all pass (15/15 in those two files). No test, assertion, invariant or safety rule was removed or
loosened. One test was adapted: the C9 hash-sensitivity case for `parameters` mutated `include_downstream=True`,
which A-09 makes invalid by design; it now mutates `dry_run` (same guarantee), and a new test asserts that no
expansion flag can be set. The A-03 expiry fault injection was retargeted to the conditional save the expiry path
uses after A-04.

### Collected-count check (V2-A part 2, 2026-10-19)

On the final tree for V2-A part 2 (`dca4cce`), `pytest --collect-only` collects **2,043** tests. Each store's full run
accounts for every collected test (passed + skipped + failed = collected), so nothing was silently deselected:

| Store | Collected | Passed | Skipped | Failed | Total |
|---|---|---|---|---|---|
| Memory | 2,043 | 2,036 | 7 | 0 | 2,043 |
| SQLite | 2,043 | 2,036 | 7 | 0 | 2,043 |
| PostgreSQL (throwaway `postgres:16`, 127.0.0.1) | 2,043 | 2,043 | 0 | 0 | 2,043 |

The 7 skips are the PostgreSQL-only tests (`test_concurrent_double_submit.py`, `test_database_portability.py`); with
PostgreSQL they run and pass, which is why that store has 7 more passes and no skips. The PostgreSQL run took 47
minutes because the machine entered standby four times; each pause was reported as `TEST PAUSED` and every affected
test passed (the per-test timeout counts running time only).

### Commits (oldest first)

| Commit | Finding(s) |
|---|---|
| `e08251a` | audit report (Gate 1) |
| `f2471c1` | A-02 rerun-safety markers from the full log, most conservative wins |
| `8190d93` | A-03 fail closed before dispatch (22 fault-injection tests) |
| `5db99f8` | A-04 conditional plan saves; concurrent double-submit test (SQLite + PostgreSQL) |
| `6110a9b` | A-05 blank LLM keys in test subprocesses |
| `447e0ad`, `b972249` | A-06, A-07, A-24 compose: 127.0.0.1 only, no `.env`, demo-profile fake (README part split off because of A-18) |
| `2a284b4` | A-18 uppercase README/SPEC/CLAUDE in git |
| `a3691db` | A-01 stale-API detection, `api_version` in `/health` |
| `f8b8c8c` | A-10 sign-in outside the global lock, atomic lockout, per-client limit |
| `0355c46`, `3501ade` | A-08 `\Z` anchors |
| `057b57a` | A-09 `include_downstream: Literal[False]` |
| `315fea5` | A-12 real auth-provider status |
| `f61b5af` | A-14 poller keeps sweeping |
| `3bb21eb` | A-16 Streamlit config in the image |
| `d01c188` | A-17 `* text=auto` |
| `06157cb` | A-22 explicit assertions |
| `327a004` | A-21 + documented A-11, A-13, A-15, A-19, A-20 |
| `083965f` | SPEC.md: OpenAI provider and provider selection |
| `bb88a2b` | A-25 fake request log over HTTP (found in Step 3) |
| (this commit) | A-26 evaluation results writable in Docker (found in the demo) |

### Safety-critical files changed (each shown as a diff before its own commit)

| File | Commit | Reason |
|---|---|---|
| `core/safety/facts.py` | A-02 | resolve rerun-safety markers from every log value, most conservative first |
| `actions/executor/executor.py` | A-03, A-04 | pre-dispatch errors end in BLOCKED; `_block` never raises; a refused compare-and-set no longer overwrites the winner |
| `actions/store.py` | A-04 | `save_plan_if_unexecuted` (conditional save) in the store contract and in-memory store |
| `actions/approval/service.py` | A-04 | approve / reject / cancel / expire / revise use the conditional save (409 if the plan moved on) |
| `security/auth.py` | A-10 | scrypt outside any lock; failure counter updated atomically |
| tests: `tests/remediation/test_executor_fail_closed.py`, `test_no_stale_overwrite.py`, `test_plan_model.py`; `tests/security/test_login_contention.py`; `tests/integration/test_concurrent_double_submit.py` | as above | new coverage; `test_plan_model.py` adaptation explained above |

Also touched in support of those fixes (not on the safety-critical list): `database/repository.py` (SQL
conditional update), `api/orchestrator.py` (halt uses the conditional save), `adapters/airflow/adapter.py`
(markers from the full log), `api/routes.py`.

### Still unverified

- Real Airflow behaviour: no run against the 2.10.5 live kit or any real Airflow in this phase.
- Real LLM diagnostic quality: MOCK only (`--live` was not run).
- The Accept dialog's inner approve button in a real browser: AppTest cannot re-enter an `@st.dialog` body; the
  identical request was sent directly. No screenshots were taken (no browser tool in this session).
- The DRY_RUN "would have cleared" execution record through the UI: with `HEALING_ENABLED=false` (ground rule) an
  approved plan is blocked at policy; the DRY_RUN record was verified through `run_guided_fix` and the test suite.
- PostgreSQL under real load and more than one API process end to end (only the store-level two-engine race was run).
- Type checking, lint and dependency vulnerability scanning (mypy/ruff/pip-audit not available offline).

## 7. Findings after Phase 8 (code review, 2026-10-13)

Found while answering four questions from the code (no change during the review). Fixes follow the same rules as section 2: tests first, a diff before each commit, and safety-critical files in their own commit.

| ID | Sev | file:line | What is wrong | Proposed fix | Status |
|---|---|---|---|---|---|
| B-01 | P1 | `adapters/airflow/adapter.py:389-404` **[SC path: feeds classification]**, `core/reasoning` remediation confidence | "Another task in the same pool succeeded after the failure" is an inference about the cause, but it is rated HIGH reliability. It can therefore lift remediation confidence to HIGH, and the approver is never told the cause-cleared basis | SPEC amendment: a cause-cleared basis of DIRECT or INFERRED. An inferred basis caps reliability at MEDIUM and adds an approver condition; conditions stay in the plan hash. Show the basis in the Remediation panel | **fixed** (SPEC `f671a15`; `tests/remediation/test_cause_cleared_basis.py`). Pool evidence is now INFERRED, MEDIUM, with a code-worded condition; HIGH needs a DIRECT item; evidence is frozen after collection; the LLM can reword rerun-safety conditions only |
| B-02 | P1 | `adapters/airflow/adapter.py:253-286`, `adapters/airflow/client.py:260-268`, `core/remediation/fix_confirmation.py:74-91` | Fix confirmation accepts any later success of the task, whatever its logical date or run type. A backfill of an older interval that runs after the failure confirms the fix | Read the later run's logical date and run type; count a success only if its logical date is on or after the failed run's; show run id, date and type with the condition "confirms the fix, not the original interval" | **fixed** (SPEC `f671a15`; `tests/remediation/test_fix_confirmation_dates.py`, with real scheduled, manual, old-date manual and backfill runs recorded from local 2.10.5 and 3.3.2 in `tests/contract/fixtures/airflow_*_run_types/`). Like-with-like dates; older or unreadable dates do not count; later-run evidence capped at MEDIUM; the code-worded condition names the run, type, date source and date |
| B-03 | P2 | `core/remediation/solution_card.py:93` | A retry blocked by UNKNOWN rerun safety (usually R8: no `[triage]` marker) was headlined "A retry could damage data", and the UI never explained the marker | The card says "safety is not proven", names the deciding rules and explains the marker. A BLOCKED headline is never LLM-written. README snippet for DAG authors. R8 unchanged | **fixed** (`tests/integration/test_marker_card.py`) |
| B-04 | P2 | `adapters/airflow/adapter.py:60-74`, `actions/verification/verifier.py:109-131` | Task duration is parsed but dropped and heartbeat is not read. Declared validation tasks are never used as data checks, so Airflow verification is always STATE_ONLY | Duration: the failed attempt is compared with the task in the 7 most recent successful runs and recorded as evidence (`core/evidence/duration.py`), so a sensor timeout reads as late upstream data. Heartbeat: not exposed per task by the Airflow 2 or 3 REST API, so not read. Declared validation tasks: still open (roadmap 3.4) | **partly fixed** in Phase 2.5 (`tests/integration/test_duration_evidence.py`) |
| B-05 | P1 | `database/repository.py:131-148`, `actions/store.py:150`, `core/evidence/freshness.py:91`, `database/repository.py:483` | Stored evidence: the app never updated evidence rows (insert-only per id), but (a) a direct database edit was undetectable (audit recorded ids only), (b) the in-memory store replaced evidence wholesale, (c) `model_copy` skipped validation, so relabelled copies were mutable, (d) `update_latest_report` could rewrite any report field, including the report's evidence copy | Record a content digest of each item in the hash-chained audit when first stored (EVIDENCE_STORED); verify on read; anything not OK is shown as such, never treated as DIRECT, and left out of re-investigation (EVIDENCE_INTEGRITY_FAILED); in-memory store append-only per id; `model_copy` re-validates and re-freezes; report updates limited to feedback fields | **fixed** (`tests/integration/test_evidence_integrity.py`). Limit: the audit chain has no external anchor, so someone who can rewrite both the evidence row and the whole audit chain is not detected |
| B-06 | P1 | `api/orchestrator.py` (approve, execute), `actions/approval/service.py` (revise) | An unexecuted plan created before the L1/L10 conditions existed could be approved under its old conditions: approval checks only the plan's own conditions, and re-validation re-derives rerun-safety conditions only. A human edit could also replace the code-generated conditions | Before approval and again before execution, the plan's L1/L10 conditions are recomputed from its verified cause-cleared evidence; if they differ, the system revises the plan (new version and hash, approvals void, HTTP 409 to the approver), and execution never proceeds on the old version. Evidence that fails its integrity check blocks approval. A human edit keeps the code-generated conditions and cannot supply or rewrite them | **fixed** (`tests/integration/test_old_plans_regenerated.py`) |
| B-07 | P2 | `core/incidents/dedup.py`, `api/routes.py` (intake) | Re-diagnosing a failed run always returned the existing incident, even when it was BLOCKED, REJECTED, EXPIRED or CANCELLED, so a run could not be diagnosed again after healing was enabled or the cause changed. A legacy pending plan (evidence without digests) was stuck: it could not be approved, and re-triage returned it | SPEC Part N amendment (`a18172c`): an explicit re-triage (POST /triage, Diagnose; never the webhook or poller) opens a new incident with fresh evidence that supersedes the old one (new terminal state SUPERSEDED, audit on both, links both ways); a pending plan on unverifiable evidence is BLOCKED first; MAX_HEALING_CYCLES counts across the chain, so re-triage is bounded. Failed Runs offers "Diagnose again" when that applies | **fixed** (`tests/integration/test_retriage_supersede.py`) |

| B-08 | P0 | `actions/executor/executor.py` (policy and live re-check), `actions/approval/service.py`, `api/routes.py` (Solution card, pending approvals) **[SC]** | Found in the interactive live rehearsal (Airflow 2.10.5, 2026-10-15). Each incident keeps the pipeline registration it was diagnosed under, and approval, policy (L6) and live re-validation (L7) read only that copy. Proven against FAKE AIRFLOW in LIVE: diagnose with healing on, an ADMIN turns the pipeline's healing switch off, an approver accepts, and a real `clearTaskInstances` (`dry_run=false`) was sent. The per-pipeline kill switch (Rule 6, L11) was ignored for incidents diagnosed before it was turned off; the same stale copy governed allowed actions, approver membership, environment risk, task policies and declared upstream dependencies. The reverse case (healing turned on after a diagnosis) left a plan that could never run while its incident stayed open, so re-triage deduplicated back to it | SPEC L6 sentence and I22: both the registration at diagnosis and the current one must allow the plan (healing on in both; actions and approvers listed in both; the riskier environment counts and a raised risk blocks; a task whose seven F1 digest fields differ counts as unknown; a declared upstream dependency the plan rests on must be declared in both; an unregistered pipeline counts as healing off). Approval, policy and the live re-check use one function (`strictest_registration`, read through `HealingStore.effective_registration`); the live re-check re-reads the registration and the halt flag; an unreadable registration ends BLOCKED before dispatch. Re-registering voids every unexecuted pending or approved plan whose diagnosis-time settings are now stale (PLAN_VOIDED_REGISTRATION_CHANGED, incident BLOCKED), so "Diagnose again" applies | **fixed** (`tests/remediation/test_registration_changes_after_diagnosis.py`, I22) |
| B-09 | P1 | `agent/triage_agent.py` (INCIDENT_CREATED), `api/orchestrator.py` (re-triage path) | Found in the same rehearsal: an incident opened by re-triage (Part N) had no `INCIDENT_CREATED` audit event, because it was written only for investigation cycle 1 and a re-triaged incident's first cycle continues the chain's count. Its trail did not match the required hero sequence (Part R) | Every new incident starts FAILURE_RECEIVED -> INCIDENT_CREATED; on re-triage that event carries `supersedes`, and the replaced incident's INCIDENT_SUPERSEDED carries `superseded_by`. A re-investigation of the same incident writes no second INCIDENT_CREATED | **fixed** (`tests/integration/test_retriage_audit.py`; 3 of its 4 tests fail without the fix) |
| B-10 | P2 | `frontend/streamlit_app.py` (main, page_connect) | Found in the same rehearsal: after a save on Connect Airflow, and when switching pages, faded copies of the previous cards stayed on screen until the slow page finished loading (Streamlit keeps stale elements at reused positions; the save message shifted every card down one slot) | The save message has a fixed slot; on a page switch the page area is first replaced by an empty slot, so the old page is dropped at once. Same-page reruns keep their elements (no flicker) | **fixed** (display only; UI startup tests pass; not yet confirmed by eye in a browser) |
| B-11 | P2 | `frontend/streamlit_app.py` (old page_evidence) | Found while redesigning the Evidence Explorer: the old page put the first 80 characters of each untrusted evidence description into an expander title, which Streamlit renders as Markdown, so a log line could shape the page (a `javascript:` link, emphasis, prompt-injection text shown as if part of the UI). Shown by `test_evidence_explorer_renders_hostile_evidence_inertly`, which fails against the old page | The redesigned page shows evidence text and values only in tables, plain text and the JSON viewer; titles, captions and labels carry only code-written words and identifiers | **fixed** (`tests/integration/test_servers_start.py`, `tests/integration/test_evidence_explorer.py`) |

## 8. Postgres not run per commit for 5549771, 2549ba8, bb17e53, 4836787, 6fe5e0d; passed at c994287, 88d94ef, a7550a5, 41f556a, b575cc2, 3f58145, 45f0fb4, 72b56a2 and 59d20c7

The last full PostgreSQL runs (throwaway `postgres:16` on 127.0.0.1) were `4df5d6d` (2026-10-21, 2,166 passed) and
`855726e` (2026-10-22, 2,189 passed). The run for `5549771` broke off part-way: from about 12:21 local time on
2026-10-22, Windows refused to load psycopg's bundled `psycopg_binary.libs\libcrypto-3-x64-*.dll` ("DLL load failed
while importing pq: An Application Control policy has blocked this file"). That run does not count, and no
PostgreSQL run has been made since. The five commits above passed only the in-memory and SQLite runs, with the 7
PostgreSQL-only tests skipped.

Cause, from the Code Integrity log: Smart App Control (policy `VerifiedAndReputableDesktop`,
`{0283ac0f-fff1-49ae-ada1-8a933130cad6}`, enforce mode) blocked that one unsigned DLL 196 times between 12:21:42 and
12:23:40, loaded by `C:\Program Files\Python312\python.exe`. No policy file, venv file or reboot changed before or
after; Smart App Control decides from cloud reputation, so its answer can change without a local change. On
2026-10-26 both installed drivers (psycopg 3.3.6 with psycopg-binary, and psycopg2-binary 2.9.13) imported with no
block.

**Run at `c994287` (2026-10-26), which contains all five commits:** PostgreSQL passed, 2,327 collected = 2,327
passed + 0 skipped + 0 failed (37 min 52 s), on a throwaway `postgres:16` at 127.0.0.1:56432 started with
`--rm` and a random, session-only password (the test guard refuses any non-localhost or non-`test_` database).
Driver: psycopg 3.3.6, `binary` implementation, libpq 18.0.4; psycopg2 was not loaded. The container was removed
and `docker ps -a` was empty afterwards. The in-memory and SQLite runs at the same head: 2,320 passed + 7 skipped
each. All three counts include 11 tests from `tests/eval/test_etl_kit.py`, which is not yet committed (the
committed tree has 2,316). The five commits were not run one by one; no bisect was needed.

**Run at `88d94ef` (2026-10-27), which contains the 15 commits after `c994287` (`5260d7f` to `88d94ef`):**
PostgreSQL passed, 2,458 collected = 2,458 passed + 0 skipped + 0 failed (43 min 22 s), on the same kind of
throwaway `postgres:16` at 127.0.0.1:56432 (`--rm`, random session-only password, localhost and `test_` guard).
Driver: psycopg 3.3.6, `binary` implementation, libpq 18.0.4; psycopg2, pg8000 and asyncpg were not loaded. The
container was removed and `docker ps -a` was empty afterwards. The in-memory and SQLite runs at `0977985` (the same
code; `88d94ef` changes only the live kit script, a comment and its result files): 2,451 passed + 7 skipped each.
The counts again include the 11 uncommitted `tests/eval/test_etl_kit.py` tests. The 15 commits were not run one by
one; no bisect was needed.

**Run at `a7550a5` (2026-10-27 to 28), which contains the 10 commits after `35730c4` (`073ccc8` to `a7550a5`: S2 user
management with schema version 4, and Stage 3):** PostgreSQL passed, 2,487 collected = 2,487 passed + 0 skipped +
0 failed, on the same kind of throwaway `postgres:16` (same guards); driver psycopg 3.3.6 `binary`, libpq 18.0.4, no
other driver loaded; the container was removed and `docker ps -a` was empty afterwards. Its wall time (16 h) is
standby, not test time. SQLite at the same head: 2,487 collected = 2,480 passed + 7 skipped + 0 failed. In memory:
2,477 passed + 7 skipped + 3 failed; the 3 were in `tests/integration/test_servers_start.py`, which ran while the
machine was in standby (two UI script timeouts flagged as paused for 955 s and 3,156 s, and one UI check in the same
module). That file, rerun alone with the machine awake, passed 26/26. The counts include the 12 uncommitted
`tests/eval/test_etl_kit.py` tests. No bisect was needed.

**S3, S4 and S5, each run on memory and SQLite in a clean worktree of its own commit, then PostgreSQL at the last
(2026-10-28).** The ETL kit and its tests are committed now (`bc374fa`), so these counts are of the committed tree.

| Commit | What | Collected | Memory | SQLite |
|---|---|---|---|---|
| `30bc6e5` | TRUSTED_PROXIES | 2,536 | 2,529 + 7 skipped | 2,529 + 7 skipped |
| `823c960` | per-connection LLM consent | 2,543 | 2,536 + 7 skipped | 2,536 + 7 skipped |
| `41f556a` | Limits page | 2,548 | 2,541 + 7 skipped | 2,541 + 7 skipped |

PostgreSQL at `41f556a`: 2,548 collected = 2,548 passed + 0 skipped + 0 failed (1 h 2 min), on a throwaway
`postgres:16` at 127.0.0.1:56432 with the same guards; driver psycopg 3.3.6 `binary`, libpq 18.0.4, no other driver
loaded; the container was removed and `docker ps -a` was empty afterwards. No failures anywhere; no bisect.

**Sign-ins through the UI (SPEC text `77a557c`, steps `838aeb4`, `ef691a7`, `4c1e555`, `b575cc2`), run at `b575cc2`
(2026-10-28 to 29) on memory and SQLite in a clean worktree of that commit, then PostgreSQL.** The four steps were
not run one by one. The run before them, at `f4e0115`, passed memory and SQLite: 2,558 collected = 2,551 passed + 7
skipped + 0 failed each.

| Store | Collected | Passed | Skipped | Failed |
|---|---|---|---|---|
| Memory | 2,610 | 2,603 | 7 | 0 |
| SQLite | 2,610 | 2,603 | 7 | 0 |
| PostgreSQL | 2,610 | 2,610 | 0 | 0 |

The 52 tests more than at `f4e0115` are the four steps' new tests (42 + 4 + 3 + 3; the `838aeb4` commit message says
40, the file count is 42). PostgreSQL took 32 min 39 s on a throwaway `postgres:16` at 127.0.0.1:56432 with the
same guards; driver psycopg 3.3.6 `binary`, libpq 18.0.4, no other driver loaded; the container was removed and
`docker ps -a` was empty afterwards, and the worktree was removed. SQLite's wall time (15 h 53 min) includes the
machine's overnight standby; memory took 16 min 28 s. No failures anywhere; no bisect.

**Data lifecycle (S6, SPEC Part X; owner's decision 2026-10-29 to build it before the new-user test), run at
`3f58145` (2026-10-29 to 30) on memory and SQLite in a clean worktree, then PostgreSQL.** Commits: `6913393` (the UI's
company name as one setting, kept as Feuji), `5a6a48a` (Part X SPEC text), `0239339` (retention purge), `a628700`
(deleting a connection), `ffa530e` (backup), `3f58145` (restore). Each step's neighbouring suites (security,
architecture, unit, integration) passed before its commit.

| Store | Collected | Passed | Skipped | Failed |
|---|---|---|---|---|
| Memory | 2,644 | 2,635 | 7 | 2 |
| SQLite | 2,644 | 2,637 | 7 | 0 |
| PostgreSQL | 2,644 | 2,644 | 0 | 0 |

The 34 tests more than at `b575cc2` are the new ones (3 + 11 + 9 + 4 + 7). The 2 memory failures were Streamlit
AppTest script timeouts (`test_airflow_role_guidance.py::test_connect_airflow_shows_the_roles_and_always_the_warning`
and `test_card_diagnose_again.py::test_diagnose_again_on_a_blocked_incident_opens_a_new_incident_that_supersedes_it[demo-admin]`),
both flagged by the harness as paused in standby (402 s and 29,619 s); the memory run's wall time, 15 h 41 min, is
mostly overnight standby. Both files, rerun alone with the machine awake: 9 passed. The same tests passed on SQLite
and PostgreSQL. PostgreSQL took 28 min 59 s on a throwaway `postgres:16` at 127.0.0.1:56432 with the same guards;
driver psycopg 3.3.6 `binary`, libpq 18.0.4, no other driver loaded; the container was removed and `docker ps -a` was
empty afterwards, and the worktree was removed. No bisect.

**New-user walkthrough fixes, run at `45f0fb4` (2026-10-30 to 2026-11-02).** A walkthrough as each new person on a
fresh deployment (MOCK LLM, FAKE AIRFLOW, DRY_RUN, real sign-in) found that a deployment's first failures, diagnosed
before healing was set up, could never be healed afterwards, plus a list of confusing screens. Commits: `e24be46`
(Delete a connection card), `a86412a` and `3607d2c` (pages by role), `f54c1a0` (SPEC: healing set up after the
diagnosis), `ba14441` (that fix: re-triage with its own budget when the setup changed and nothing was tried; reject
for an approver listed now; the card says healing is not set up), `b9855ae`, `70d2776` and `5e94bef` (UI and CLI
fixes), `45f0fb4` (two new subprocess tests blank the LLM keys as A-05 recognises). A repeat walkthrough on a fresh
deployment went end to end without any of the earlier problems.

| Store | Collected | Passed | Skipped | Failed |
|---|---|---|---|---|
| Memory | 2,684 | 2,677 | 7 | 0 |
| SQLite | 2,684 | 2,677 | 7 | 0 |
| PostgreSQL | 2,684 | 2,684 | 0 | 0 |

The earlier run at `5e94bef` failed the A-05 check on memory and SQLite (fixed in `45f0fb4`), and on SQLite also three
UI tests the harness flagged as paused in standby (the machine slept over a weekend); all of them pass above.
PostgreSQL took 43 min 42 s on a throwaway `postgres:16` at 127.0.0.1:56432 with the same guards; driver psycopg 3.3.6
`binary`, libpq 18.0.4, no other driver loaded; the container was removed and `docker ps -a` was empty afterwards.
Memory and SQLite ran in the main tree at `45f0fb4`, one after the other. Three existing cycle-limit tests now block
their plan with the admin halt instead of turning healing on (which is now a setup change), so they still test the
cap without a setup change. No bisect.

**Second new-user walkthrough, run at `72b56a2` (2026-11-02).** A broader walkthrough (the manual-fix path, every
read page as each role, account care, deleting a connection) found that an incident of a deleted connection could not
be closed and its Solution card returned 404, that the "If you accept" box stayed after a fix was reported, and that
HALT was shown to every role. Commits: `c20e9aa` (SPEC Part X: closing stays available after a delete; Part M: the
shared sign-in budget without a proxy), `72b56a2` (the fixes; README and Limits page note the shared budget).

| Store | Collected | Passed | Skipped | Failed |
|---|---|---|---|---|
| Memory | 2,687 | 2,679 | 7 | 1 |
| SQLite | 2,687 | 2,680 | 7 | 0 |
| PostgreSQL | 2,687 | 2,687 | 0 | 0 |

The memory failure was `test_a_wall_clock_change_never_produces_the_note`: its child process timed out after a
negative interval, because the machine's clock jumped in standby during the run; its file passes alone (6 of 6). No
test was changed. Memory ran in the main tree with the same changes uncommitted; SQLite ran in a clean worktree of
`72b56a2` (removed afterwards); PostgreSQL took 53 min 40 s on a throwaway `postgres:16` at 127.0.0.1:56432 with the
same guards, and the container was removed (`docker ps -a` empty afterwards). No bisect.

**Third new-user walkthrough, run at `59d20c7` (2026-11-02 to 2026-11-03).** Three fresh deployments: asking an admin
for healing, rejecting and diagnosing again, approving, reviewing a diagnosis, the read pages as a viewer, a HIGH-risk
plan of a production run with two approvers, Paste a failure, and a run that recovered on retry. It found a dead end:
in a team with one admin, both approvers get APPROVER from that admin, so the second approval never counts (L5) and
nothing said why. Commits: `ec936b1` (SPEC L5: an uncounted approval says why and how to get one that counts),
`0714789` (that message, after Approve, on the plan panel and in the Accept & fix dialog), `4d2a230` (an empty
approver list no longer says "ADMIN only"), `a131d83` (Ask an admin on Pipelines for an engineer), `a5a35bb`
(Reports labels a finished dry run as Overview does), `8150807` (approvals used by the run show as given),
`59d20c7` (the audit chain check answers in a sentence). Every change is display only; no count or rule changed.

| Store | Collected | Passed | Skipped | Failed |
|---|---|---|---|---|
| Memory | 2,701 | 2,694 | 7 | 0 |
| SQLite | 2,701 | 2,694 | 7 | 0 |
| PostgreSQL | 2,701 | 2,701 | 0 | 0 |

Memory and SQLite ran in a clean worktree of `59d20c7` (removed afterwards). PostgreSQL ran on a throwaway
`postgres:16` at 127.0.0.1:56432 with the same guards; pytest reported 15 h 55 min because the machine slept during
the run; the container was removed (`docker ps -a` empty afterwards). No bisect.
