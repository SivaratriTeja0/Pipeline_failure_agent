"""Databricks ETL demo for the triage agent: extract -> transform -> load_gold -> publish_summary.

For the owner's own local Docker Airflow (3.x, Databricks provider installed), not for shared Airflow.

What happens:
- load_gold fails on its first try with "Connection reset by peer" (a deliberate, labelled fault in the notebook,
  raised before anything is written) and succeeds when it is cleared, because clearing gives it a new try number;
- Airflow's own retry is off (retries=0), so the failure stays failed and the agent has something to diagnose;
- check_databricks_reachable runs only after load_gold failed (trigger_rule one_failed), in the same pool, and only
  lists one Databricks job (a GET). Its success is the agent's evidence that the connection works again
  (an INFERRED basis: another task on the same pool, not load_gold itself);
- every write overwrites only the run's own date, so running a step again gives the same final state.

It reuses the existing setup of retail_pipeline_dag.py: the Airflow connection Databricks_Connection, serverless
compute (no cluster id), and the notebook folder in the Variable retail_notebook_base_path. Upload
notebooks/triage_demo_etl.py into that folder as a notebook named triage_demo_etl.

Manual trigger only (schedule=None). Nothing here sets a Variable or triggers another DAG.
"""

from __future__ import annotations

import pendulum
from airflow.providers.databricks.hooks.databricks import DatabricksHook
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

DATABRICKS_CONN_ID = "Databricks_Connection"
NOTEBOOK_PATH = "{{ var.value.retail_notebook_base_path }}/triage_demo_etl"
TASK_TIMEOUT = pendulum.duration(minutes=30)

DEFAULT_ARGS = {
    "owner": "retail-data-eng",
    # Off on purpose: an Airflow retry would succeed on try 2 by itself, and the agent would rightly say no action
    # is required. With retries off, recovery is the agent's plan, approved by a person.
    "retries": 0,
}


def notebook_run(step: str) -> dict:
    """One serverless notebook run of the demo notebook for one step (no cluster: serverless compute)."""
    return {
        "run_name": f"triage_dbx_etl.{step}",
        "tasks": [{
            "task_key": step,
            "notebook_task": {
                "notebook_path": NOTEBOOK_PATH,
                "base_parameters": {"step": step, "run_date": "{{ ds }}", "try_number": "{{ ti.try_number }}"},
            },
        }],
    }


def databricks_reachable() -> str:
    """Read-only reachability check: lists at most one job through the same Airflow connection."""
    jobs = DatabricksHook(databricks_conn_id=DATABRICKS_CONN_ID).list_jobs(limit=1)
    return f"Databricks reachable: listed {len(jobs)} job(s)"


with DAG(
    dag_id="triage_dbx_etl",
    description="Databricks ETL demo for the triage agent: load_gold fails once with a connection reset",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["triage-demo", "databricks", "serverless"],
) as dag:
    extract_orders = DatabricksSubmitRunOperator(
        task_id="extract_orders", databricks_conn_id=DATABRICKS_CONN_ID, json=notebook_run("extract"),
        execution_timeout=TASK_TIMEOUT, wait_for_termination=True)
    transform_orders = DatabricksSubmitRunOperator(
        task_id="transform_orders", databricks_conn_id=DATABRICKS_CONN_ID, json=notebook_run("transform"),
        execution_timeout=TASK_TIMEOUT, wait_for_termination=True)
    load_gold = DatabricksSubmitRunOperator(
        task_id="load_gold", databricks_conn_id=DATABRICKS_CONN_ID, json=notebook_run("load"),
        execution_timeout=TASK_TIMEOUT, wait_for_termination=True)
    publish_summary = DatabricksSubmitRunOperator(
        task_id="publish_summary", databricks_conn_id=DATABRICKS_CONN_ID, json=notebook_run("publish"),
        execution_timeout=TASK_TIMEOUT, wait_for_termination=True)
    check_databricks_reachable = PythonOperator(
        task_id="check_databricks_reachable", python_callable=databricks_reachable,
        trigger_rule="one_failed", pool="default_pool")

    extract_orders >> transform_orders >> load_gold >> publish_summary
    load_gold >> check_databricks_reachable
