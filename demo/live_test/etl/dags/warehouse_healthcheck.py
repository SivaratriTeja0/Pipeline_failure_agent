"""Warehouse health check (realistic live test), scheduled @once.

The sensor (reschedule mode) waits until load_daily_sales has had its first attempt; warehouse_ping then starts and
succeeds in default_pool, the pool the load runs in, with the same warehouse connection. That later success is the
agent's (INFERRED) evidence that the warehouse outage has cleared. Without it the agent reports MANUAL_FIX_REQUIRED.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

import etl_logic

with DAG(dag_id="warehouse_healthcheck", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         default_args={"retries": 0}, tags=["triage-etl-live"]) as dag:
    wait = PythonSensor(task_id="wait_for_load_attempt", python_callable=etl_logic.load_has_failed,
                        mode="reschedule", poke_interval=5, timeout=900)
    wait >> PythonOperator(task_id="warehouse_ping", pool="default_pool", python_callable=etl_logic.warehouse_ping)
