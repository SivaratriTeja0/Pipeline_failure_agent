# Databricks ETL demo: a failure the agent can heal

A small Databricks ETL run by Airflow, with one deliberate fault, to show the agent's whole path on your own Airflow:
diagnosis, a plan, approval, and (in DRY_RUN) the clear it would send.

For the owner's own local Docker Airflow only. **DRY_RUN only**: the agent sends no clear request. LIVE is a separate
decision, after the writer-token probe in `docs/airflow_compat.md`.

## What is in it

| File | Goes to |
|---|---|
| `dags/triage_dbx_etl.py` | your Airflow `dags` folder |
| `notebooks/triage_demo_etl.py` | your Databricks workspace, as a notebook named `triage_demo_etl` |

The DAG `triage_dbx_etl` (manual trigger, Airflow retries off):

```
extract_orders -> transform_orders -> load_gold -> publish_summary
                                      load_gold -> check_databricks_reachable   (runs only if load_gold failed)
```

- `load_gold` fails on try 1 with `Connection reset by peer`, raised **before it writes anything**. Cleared, it runs
  as try 2 and succeeds. This fault is deliberate and labelled in the notebook.
- `check_databricks_reachable` lists one Databricks job (a read) after the failure, in the same pool. Its success is
  the agent's evidence that the connection works again. The agent marks it INFERRED (another task, not `load_gold`
  itself), so the approver is asked to acknowledge that.
- Every step overwrites only the rows of the run's own date in schema `triage_demo`, so running it again gives the same
  result. You state this to the agent as the owner (step 5); the agent does not read it from the code.

It reuses your existing setup: the connection `Databricks_Connection`, serverless compute, and the notebook folder in
the Variable `retail_notebook_base_path`. No new Variable or connection is needed.

## Steps

1. **Databricks.** Workspace → the folder named in `retail_notebook_base_path` → Import → File →
   `notebooks/triage_demo_etl.py`. Make sure the notebook is called exactly `triage_demo_etl`.
2. **Airflow.** Copy `dags/triage_dbx_etl.py` into `...\Documents\Airflow-Docker\dags`. Wait until `triage_dbx_etl`
   appears in the Airflow UI with no import error.
3. **Run it once.** Unpause `triage_dbx_etl` and press Trigger once. Expected end state:
   `extract_orders` and `transform_orders` success, `load_gold` failed, `publish_summary` upstream_failed,
   `check_databricks_reachable` success, and the run failed. Note the time.
4. **Start the agent** (Stage 2 settings: healing on, DRY_RUN):
   `C:\Pipeline_failure_agent\.venv\Scripts\python.exe C:\Users\i-teja.sivaratri\triage-stage1\start_agent.py`.
   Check that the banners say DRY_RUN and MOCK.
5. **Import the pipeline** (ENGINEER), on Connect Airflow → Import, `triage_dbx_etl`. Answers for `load_gold`:
   task type overwrite, write mode overwrite, idempotent yes, state mechanism none. Answer the other tasks the same
   way, or "don't know" where you are not sure. Then on Register Pipeline, give `load_gold` an owner idempotency
   declaration, with both statements yes (same final state; no external side effects).
6. **Healing setup** (HUMAN ADMIN):
   - save the write account (`triage_writer` token) for the connection; in DRY_RUN it shows "not verified in DRY_RUN";
   - turn the pipeline's healing switch on;
   - allow RETRY_FAILED_TASK;
   - list an approver, a HUMAN principal with APPROVER. Create one on Users if needed; an ADMIN without APPROVER cannot
     approve.

   The healing checklist on Pipelines should then show nothing missing except LIVE.
7. **Diagnose**, within 24 hours of the failure (older evidence is STALE): Failed Runs → `triage_dbx_etl` →
   `load_gold` → Diagnose. Expected:
   - category NETWORK_CONNECTIVITY;
   - rerun safety SAFE_WITH_CONDITIONS, resting on your declaration;
   - remediation confidence MEDIUM, class AUTOMATABLE;
   - plan RETRY_FAILED_TASK, scope FAILED_TASK, task list `load_gold` and `publish_summary` (never the tasks that
     succeeded);
   - conditions to acknowledge: your declaration, and the cause inferred from another task in `default_pool`.
8. **Approve** as the approver, ticking every condition. In DRY_RUN the agent records "would have cleared" and sends
   nothing.
9. **Prove nothing was sent.** Take a timestamp just before step 8, then search Airflow's API server log since then
   for `clearTaskInstances`. It must print nothing.
10. **Finish the run yourself (optional).** In Airflow, clear `load_gold` with downstream. It runs as try 2 and
    succeeds, and so does `publish_summary`. That is your action, not the agent's.

## If the card says something else

- **MANUAL_FIX_REQUIRED, "healing is not set up"**: the checklist names what is missing.
- **MANUAL_FIX_REQUIRED, no cause-cleared evidence**: `check_databricks_reachable` did not succeed, so the agent cannot
  see that Databricks is reachable again. That is correct; look at that task's log.
- **BLOCKED, rerun safety UNKNOWN**: the declaration is missing or invalid (task type, state mechanism or idempotent
  answer), or the policy changed after declaring.
- **NO_ACTION_REQUIRED, transient recovered**: Airflow retried by itself. The DAG sets `retries: 0`; check that nothing
  overrides it.
- **Not a network category**: the Databricks provider controls how much of the notebook's error reaches the Airflow
  log. Send me the failed attempt's log lines and I will look. The rules are not changed to fit a demo.

Not yet run end to end: written 2026-11-12, checked by `tests/unit/test_databricks_etl_demo.py` (text and AST only).
