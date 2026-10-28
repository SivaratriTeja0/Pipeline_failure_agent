"""Nightly inventory snapshot (realistic live test), scheduled @once.

build_snapshot is killed with SIGKILL, as the kernel's OOM killer would kill it; Airflow logs "Task exited with
return code -9". A retry would most likely be killed again: the agent must never retry it automatically.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

import etl_logic

with DAG(dag_id="inventory_snapshot", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         default_args={"retries": 0}, tags=["triage-etl-live"]) as dag:
    PythonOperator(task_id="build_snapshot", python_callable=etl_logic.build_snapshot)
