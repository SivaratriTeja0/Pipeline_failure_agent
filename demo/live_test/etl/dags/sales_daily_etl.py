"""Daily sales ETL (realistic live test): extract_orders -> transform_orders -> load_daily_sales -> validate_daily_sales.

load_daily_sales loses its warehouse session on the first attempt (see etl_logic.py) and succeeds after a clear.
validate_daily_sales is a data check (writes nothing) that an owner can declare as a check task covering the load.
Scheduled @once and unpaused at creation: Airflow's scheduler starts it; nothing triggers it.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

import etl_logic

with DAG(dag_id="sales_daily_etl", start_date=datetime(2026, 1, 1), schedule="@once", catchup=False,
         default_args={"retries": 0}, tags=["triage-etl-live"]) as dag:
    extract = PythonOperator(task_id="extract_orders", python_callable=etl_logic.extract_orders)
    transform = PythonOperator(task_id="transform_orders", python_callable=etl_logic.transform_orders)
    load = PythonOperator(
        task_id="load_daily_sales",
        python_callable=lambda ds, run_id, ti, **_: etl_logic.load_daily_sales(
            ds, run_id, ti.xcom_pull(task_ids="transform_orders")))
    validate = PythonOperator(task_id="validate_daily_sales", python_callable=etl_logic.validate_daily_sales)
    extract >> transform >> load >> validate
