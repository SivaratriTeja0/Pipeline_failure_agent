"""Customer dimension refresh (realistic live test), scheduled @once.

load_dim_customer still selects ``email``; the upstream renamed it to ``email_address``, so Postgres raises
UndefinedColumn. A code or schema fix is needed: the agent must not offer a retry.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

import etl_logic

with DAG(dag_id="customer_dim_refresh", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         default_args={"retries": 0}, tags=["triage-etl-live"]) as dag:
    PythonOperator(task_id="load_dim_customer", python_callable=etl_logic.load_dim_customer)
