# Run verification (Step 3)

Date 2026-10-12, Windows 11 host, Docker Desktop 29.8.0 in **Linux containers** mode. Every run used the MOCK LLM,
DEMO MODE, `AUTH_PROVIDER=demo`, `HEALING_ENABLED=false` and `HEALING_EXECUTION_MODE=DRY_RUN`. No run used a real
Airflow, the `live_test` Airflow container (left stopped, untouched), a real LLM or `--live` against anything but the
in-process fake. Secrets are not shown: `.env` was never read; LLM keys were blanked explicitly in every process.

## 0. Before starting

| Check | Result |
|---|---|
| Listeners on 8000 / 8501 / 8080 / 8081 | none; nothing had to be stopped |
| Running containers | none (`live_test-airflow-1` exited, left as is) |

## 1. Virtual environment rebuilt (audit A-01)

The `.venv` had been moved from OneDrive, so `uvicorn.exe` / `streamlit.exe` still pointed at a Python that no longer
existed. It was recreated in place (PyPI used for `requirements.txt` only):

```bash
mv .venv .venv.old                                   # backup until the new one was proven
"/c/Program Files/Python312/python.exe" -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements.txt
```

Two packages were then blocked by **Windows Application Control** ("DLL load failed ... An Application Control policy
has blocked this file"): SQLAlchemy's compiled extension and numpy 2.5.4's `mtrand` (numpy is a Streamlit
dependency). Fix, matching the old (working) environment exactly:

```bash
DISABLE_SQLALCHEMY_CEXT=1 .venv/Scripts/python.exe -m pip install --force-reinstall --no-deps --no-binary sqlalchemy "sqlalchemy==2.1.4"   # as documented in README
.venv/Scripts/python.exe -m pip install -r requirements.txt -c old_constraints.txt   # pip freeze of the old venv
```

Result: identical package set to the old venv (SQLAlchemy pure Python in both); launchers work
(`uvicorn 0.54.0`, `Streamlit 1.65.0`); full suite green; `.venv.old` removed. Note: a fresh install on this
machine picks newer releases (e.g. numpy 2.5.4) that Application Control may block; this is the practical cost of
range-only requirements (audit A-19).

## 2. Throwaway PostgreSQL (audit A-04 / A-23)

```bash
docker run -d --rm --name triage-pg-test -p 127.0.0.1:55432:5432 -e POSTGRES_PASSWORD=<random, scratch file> -e POSTGRES_DB=triage_test postgres:16
TEST_POSTGRES_URL=postgresql://postgres:<random>@127.0.0.1:55432/triage_test pytest tests/integration/test_database_portability.py tests/integration/test_concurrent_double_submit.py
docker stop triage-pg-test        # --rm removed it; the password file was deleted
```

Result: **15 passed** (the 2 previously skipped tests + 5 rounds of a two-engine concurrent double submit: exactly one
winner each time, approval consumed once, one execution row, the loser's stale block refused).

## 3. Docker (`docker compose`)

```bash
docker compose --profile demo up --build -d          # Docker Hub: python:3.12.7-slim; PyPI: requirements.txt
```

| Check | Command | Result |
|---|---|---|
| Containers | `docker compose --profile demo ps` | `api`, `ui`, `fake-airflow` all **healthy**; ports `127.0.0.1:8000`, `127.0.0.1:8501`, `127.0.0.1:8081` only |
| API health | `curl http://127.0.0.1:8000/health` | `status ok`, `api_version 0.7.0`, banners `llm_mode MOCK`, `demo_mode`, `dry_run`, `fake_airflow`, `demo_clock`, `healing_enabled false`, `execution_mode DRY_RUN` |
| Phase 7 routes | `curl http://127.0.0.1:8000/openapi.json` | `/airflow-connections` (GET, POST), `.../dags`, `.../failed-runs`, `.../pipelines`, `.../test`, `.../write-credentials`, `/incidents/{id}/progress`, `/incidents/{id}/fix-applied`, `/remediation/{id}/approve` |
| API container identity / env | `docker exec ... id; env` | uid 10001 `triage` (non-root); `DEMO_MODE=true`, `AUTH_PROVIDER=demo`, `HEALING_ENABLED=false`, `HEALING_EXECUTION_MODE=DRY_RUN`, `AIRFLOW_ALLOWED_HOSTS=fake-airflow`; **no** `ANTHROPIC_API_KEY` / `OPENAI_API_KEY` variables (`.env` is no longer loaded) |

### Hero through the UI's own calls (container fake `http://fake-airflow:8081`)

Script: same HTTP calls and demo headers the Streamlit UI makes (`hero_ui_flow.py`, scratch).

| Step (UI page) | Result |
|---|---|
| Connect Airflow: add connection | created; `read_auth env_reference` (`env:DEMO_AIRFLOW_USERNAME` / `env:DEMO_AIRFLOW_PASSWORD`); test `ok`, Airflow `2.10.5` |
| Import pipeline (answers: upsert / repeat-safe yes / state none / no overlap) | `sales_etl` registered, `healing_enabled false` |
| Write access for healing | demo-engineer **403**; demo-admin stored (needed: without write access the agent only guides, so the first attempt was MANUAL_FIX_REQUIRED, "healing NOT_APPLICABLE", by design) |
| Failed Runs | 1 run (`sales_etl`, `scheduled__2026-10-08T00:00:00+00:00`, task `load`), **no 404** |
| Diagnose | `NETWORK_CONNECTIVITY`, confidence MEDIUM, rerun **SAFE**, **AUTOMATABLE**, state AWAITING_APPROVAL |
| Solution card | `AUTO_RETRY`, primary action **Accept & fix**; "I would only record that I would clear these 2 task instance(s) ... load (try 1, failed), publish (try 0, upstream_failed) ... DRY_RUN: nothing in Airflow will change." |
| Accept dialog | plan `RETRY_FAILED_TASK` / `FAILED_TASK`, tasks `load`, `publish`, risk LOW, 1 approval; shows **"DRY_RUN: the agent will only record what it would have cleared. Nothing in Airflow changes."** |
| Approve (the dialog's request, as demo-admin) | 200, `complete`, `decided_by demo-admin`, audit `APPROVAL_GRANTED` by `HUMAN:demo-admin` |
| Tracker | **BLOCKED**, "Healing is turned off: nothing was changed"; stage shown as "Not fixed: healing off" (skipped), Healthy *pending*; the outcome names the block reason; `healthy false` |
| Plan | `execution_status BLOCKED`, `executed false`; block reason `HEALING_ENABLED=false; pipeline healing_enabled=false; RETRY_FAILED_TASK not in allowed_actions` (fail closed, as the ground rules require) |
| Fake Airflow request log | 53 requests, **0 non-GET** (nothing reached the clear endpoint, not even a dry-run listing) |
| Audit chain | valid |

With `HEALING_ENABLED=false` (ground rule) an approved plan stops at policy, so the tracker shows "Blocked", not
the DRY_RUN "would have cleared" outcome. That DRY_RUN execution record (`EXECUTION_DRY_RUN`, "Dry run complete:
nothing was changed", never Healthy) is shown by `run_guided_fix` below, which enables healing only inside its own
in-process DRY_RUN demo.

### UI rendered inside the `ui` container (Streamlit AppTest against `http://api:8000`)

| Page | Exceptions | Errors | "Not Found" / "no route" | Banners |
|---|---|---|---|---|
| Overview, Connect Airflow, Failed Runs, Settings, Incident Details | 0 | none | **no** | `llm_mode=MOCK`, `DEMO MODE`, `FAKE AIRFLOW (DEMO)`, `DEMO CLOCK`, `DRY_RUN`, `State-only verification`; no `LIVE EXECUTION` chip |

Failed Runs lists the hero run; Incident Details shows **Accept & fix**; clicking it opens the dialog with the exact
task table and the DRY_RUN warning, and its approve button is enabled. Clicking that inner button in AppTest did
not reach the API (AppTest reruns the whole script, so the `@st.dialog` body is not re-entered); the identical
request was sent directly instead (above). **Not verified in a real browser** (no browser tool in this session; no
screenshots taken).

### Guided-fix demo

```bash
docker exec -w /app pipeline_failure_agent-api-1 python -m demo.scenarios.run_guided_fix          # exit 0, 5 scenarios
docker exec -w /app pipeline_failure_agent-api-1 python -m demo.scenarios.run_guided_fix --live   # exit 0, in-process fake only
```

Scenarios: 1 hero transient connection reset; 2 code bug, guided fix, confirmed, approved rerun; 3 fix claimed but
not applied; 4 expired credentials; 5 poisoned log tries to put code on the card. DRY_RUN tracker:
`... Dry run:done -> Verifying:skipped -> Healthy:skipped` (never Healthy in DRY_RUN; shown as finished, not failed).

### Shutdown

```bash
docker compose --profile demo down -v
docker ps -a        # only live_test-airflow-1 (pre-existing, exited) remains
```

## 4. Host (no Docker)

```bash
export ANTHROPIC_API_KEY= OPENAI_API_KEY= LLM_PROVIDER=auto DEMO_MODE=true AUTH_PROVIDER=demo HEALING_ENABLED=false \
       HEALING_EXECUTION_MODE=DRY_RUN AIRFLOW_API_BASE_URL= DATABASE_URL=sqlite:///<scratch>/host_triage.db \
       DEMO_AIRFLOW_USERNAME=demo-reader DEMO_AIRFLOW_PASSWORD=demo-only-not-a-secret
python -m uvicorn api.main:app --host 127.0.0.1 --port 8000
TRIAGE_API_URL=http://127.0.0.1:8000 python -m streamlit run frontend/streamlit_app.py --server.address 127.0.0.1 --server.port 8501 --server.headless true
```

(Explicit values win over `.env`, which `api/main.py` loads with `load_dotenv()`. A temporary SQLite database was
used instead of the desktop PostgreSQL so no demo data lands in it.)

| Check | Result |
|---|---|
| `/health`, UI `/_stcore/health` | ok / ok; `api_version 0.7.0`; MOCK, DEMO MODE, DRY_RUN, FAKE AIRFLOW, DEMO CLOCK |
| Phase 7 routes | present (same list as Docker) |
| Hero (in-process fake `http://fake-airflow`) | connect `demo: true`; Failed Runs 1 run, no 404; Diagnose AUTOMATABLE; card Accept & fix + DRY_RUN wording; approve â†’ **BLOCKED** at policy, tracker "Blocked (nothing was changed)", `healthy false`, `executed false`; audit chain valid |
| UI pages (AppTest against the host API) | same as Docker: 0 exceptions, no errors, no "Not Found", all banners |
| `python -m demo.scenarios.run_guided_fix` / `--live` | exit 0 / exit 0, five scenarios each |
| Shutdown | both host servers stopped; 8000 / 8501 / 8080 / 8081 free |

## 5. Test suite

| Point | Result |
|---|---|
| Baseline (`phase7-green`) | 1,076 collected: 1,074 passed, 2 skipped |
| Final (rebuilt venv) | **1,149 passed, 7 skipped** (the 7 skips are PostgreSQL-only; all pass with `TEST_POSTGRES_URL`, see section 2) |
