"""Throwaway downstream DAG for the local LIVE test, scheduled ``@once`` (the scheduler starts it; nothing triggers it).

``wait_for_upstream`` waits for the ``triage_live_upstream`` run for the same logical date (both DAGs are ``@once``
from the same start date) and times out after SENSOR_TIMEOUT_SECONDS, before the upstream's automatic retry
succeeds; ``report`` is then upstream_failed. The agent should read it as a late upstream (UPSTREAM_DEPENDENCY,
the sensor waited), not a network failure. Once the upstream run has succeeded, clearing the sensor lets it pass.

Poke mode on purpose: the sensor holds Airflow 2's only executor slot while it waits, so nothing else (not the
upstream retry) can run during that minute, and its recorded duration is the full wait. A high priority weight
starts it ahead of the other DAGs' tasks."""

from datetime import datetime

from airflow import DAG

try:  # Airflow 3: operators and sensors live in the standard provider
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
except ImportError:  # Airflow 2.x
    from airflow.operators.python import PythonOperator
    from airflow.sensors.external_task import ExternalTaskSensor

from live_test_logic import SENSOR_TIMEOUT_SECONDS

with DAG(dag_id="triage_live_downstream", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         default_args={"retries": 0}, tags=["triage-live-test"]) as dag:
    wait = ExternalTaskSensor(task_id="wait_for_upstream", external_dag_id="triage_live_upstream",
                              external_task_id=None, mode="poke", poke_interval=10,
                              timeout=SENSOR_TIMEOUT_SECONDS, priority_weight=100)
    report = PythonOperator(task_id="report", python_callable=lambda: "reported")
    wait >> report
