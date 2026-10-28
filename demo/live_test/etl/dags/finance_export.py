"""Finance export (realistic live test), scheduled @once.

export_to_finance uses the Airflow connection ``finance_sftp``, which nobody created in this Airflow. A
configuration fix is needed (create the connection); the agent must not offer a retry.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

import etl_logic

with DAG(dag_id="finance_export", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         default_args={"retries": 0}, tags=["triage-etl-live"]) as dag:
    PythonOperator(task_id="export_to_finance", python_callable=etl_logic.export_to_finance)
