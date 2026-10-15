"""Throwaway upstream DAG for the local LIVE test, scheduled ``@once`` (the scheduler starts it; nothing triggers it).

``export`` fails on its first attempt and succeeds on Airflow's own automatic retry, UPSTREAM_RETRY_DELAY_SECONDS
later. By then ``triage_live_downstream.wait_for_upstream`` has timed out, so the upstream run succeeds for the same
date AFTER the downstream failure: the agent's DIRECT cause-cleared evidence for a declared upstream dependency."""

from datetime import datetime, timedelta

from airflow import DAG

try:  # Airflow 3: operators live in the standard provider
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x
    from airflow.operators.python import PythonOperator

from live_test_logic import UPSTREAM_RETRY_DELAY_SECONDS, export

with DAG(dag_id="triage_live_upstream", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         tags=["triage-live-test"]) as dag:
    PythonOperator(task_id="export", python_callable=lambda run_id, **_: export(run_id),
                   retries=1, retry_delay=timedelta(seconds=UPSTREAM_RETRY_DELAY_SECONDS))
