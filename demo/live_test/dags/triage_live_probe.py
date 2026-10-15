"""Probe DAG for the local LIVE test, scheduled ``@once`` (the scheduler starts it; nothing triggers it).

Its first task, a sensor in reschedule mode, waits until ``load`` has failed in both ``triage_live_test`` and
``triage_live_declared``; ``connectivity_probe`` then starts and succeeds in ``default_pool``, the same pool as both
``load`` tasks. That later success on a shared pool is the cause-cleared evidence the agent requires for a network
failure (INFERRED basis). Without it the agent correctly reports MANUAL_FIX_REQUIRED."""

from datetime import datetime

from airflow import DAG

try:  # Airflow 3: operators and sensors live in the standard provider
    from airflow.providers.standard.operators.python import PythonOperator
    from airflow.providers.standard.sensors.python import PythonSensor
except ImportError:  # Airflow 2.x
    from airflow.operators.python import PythonOperator
    from airflow.sensors.python import PythonSensor

from live_test_logic import load_has_failed

with DAG(dag_id="triage_live_probe", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         default_args={"retries": 0}, tags=["triage-live-test"]) as dag:
    # The sensor holds the run until both loads have failed (reschedule mode: it frees its executor slot between
    # checks);
    # connectivity_probe therefore STARTS after the failure, which is what the agent's cause-cleared check requires
    # (start_date >= the failure time, same pool).
    wait = PythonSensor(task_id="wait_for_load_failure", python_callable=load_has_failed, mode="reschedule",
                        poke_interval=5, timeout=900)
    wait >> PythonOperator(task_id="connectivity_probe", pool="default_pool", python_callable=lambda: "reachable")
