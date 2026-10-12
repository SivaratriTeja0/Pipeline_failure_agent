"""Probe DAG for the local LIVE test: one task in ``default_pool`` (the same pool as ``triage_live_test.load``)
that succeeds. Trigger it AFTER ``load`` has failed; its success is the cause-cleared evidence the agent
requires for a network failure (a later success on a shared pool). Without it the agent correctly reports
MANUAL_FIX_REQUIRED."""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

with DAG(dag_id="triage_live_probe", start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
         default_args={"retries": 0}, tags=["triage-live-test"]) as dag:
    PythonOperator(task_id="connectivity_probe", pool="default_pool", python_callable=lambda: "reachable")
