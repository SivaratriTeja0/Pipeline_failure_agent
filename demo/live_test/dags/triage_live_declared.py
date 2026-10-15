"""Throwaway DAG for the local LIVE test: the hero (extract -> load -> publish) without the rerun-safety marker.

``load`` fails once with a connection reset, like the hero, but logs no ``[triage]`` line, so the agent cannot tell
whether the failed attempt wrote anything (target write UNKNOWN). Rule R8 keeps a rerun BLOCKED until the owner
declares the task idempotent (SPEC F1). Scheduled ``@once``: the scheduler creates the run; no code triggers it."""

from datetime import datetime

from airflow import DAG

try:  # Airflow 3: operators live in the standard provider
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow.operators.python import PythonOperator

from live_test_logic import DECLARED_DAG, load

with DAG(dag_id="triage_live_declared", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         default_args={"retries": 0}, tags=["triage-live-test"]) as dag:
    extract = PythonOperator(task_id="extract", python_callable=lambda: "extracted")
    load_task = PythonOperator(task_id="load",
                               python_callable=lambda run_id, **_: load(run_id, dag_id=DECLARED_DAG, marker=False))
    publish = PythonOperator(task_id="publish", python_callable=lambda: "published")
    extract >> load_task >> publish
