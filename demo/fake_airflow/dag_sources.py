"""FAKE AIRFLOW (DEMO): the DAG files the fake serves through GET /dagSources/{file_token} (SPEC Part H).

Only sales_etl has one: the hero's traceback goes through line 42 (``cursor.execute(MERGE_SQL)``) into psycopg2.
Other DAGs have no file here, so the fake answers 404 and the agent shows the excerpt as unavailable. Demo data only.
"""

LAST_PARSED_TIME = "2026-10-09T00:00:30+00:00"

_SALES_ETL = '''"""FAKE AIRFLOW (DEMO) sales_etl: extract -> load -> publish. Demo data only."""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

MERGE_SQL = """
MERGE INTO analytics.sales AS t
USING staging.sales AS s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET amount = s.amount
WHEN NOT MATCHED THEN INSERT (order_id, amount) VALUES (s.order_id, s.amount)
"""


def extract(**context):
    rows = context["ti"].xcom_pull(task_ids=None) or []
    return len(rows)


def connect():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="warehouse").get_conn()


def report(rows):
    print(f"[triage] target_write=none_confirmed failure_stage=pre_write rows={rows}")


def load(**context):
    """Merge the staged rows into analytics.sales (idempotent upsert by order_id)."""
    rows = context["ti"].xcom_pull(task_ids="extract")
    report(rows)
    conn = connect()
    conn.autocommit = False
    cursor = conn.cursor()
    cursor.execute("SET search_path TO analytics")
    cursor.execute("SET statement_timeout TO 600000")
    cursor.execute("SET lock_timeout TO 30000")
    staged = rows or 0
    cursor.execute(MERGE_SQL)
    merged = cursor.rowcount
    conn.commit()
    cursor.close()
    conn.close()
    return merged if merged >= 0 else staged


def publish(**context):
    return "published"


with DAG("sales_etl", start_date=datetime(2026, 10, 1), schedule="@daily", catchup=False) as dag:
    t_extract = PythonOperator(task_id="extract", python_callable=extract)
    t_load = PythonOperator(task_id="load", python_callable=load)
    t_publish = PythonOperator(task_id="publish", python_callable=publish)
    t_extract >> t_load >> t_publish
'''

_SOURCES = {"sales_etl": _SALES_ETL}


def default_source(dag_id: str) -> str | None:
    return _SOURCES.get(dag_id)


def file_token(dag_id: str) -> str:
    """The fake's stand-in for Airflow's signed file token (URL-safe, not a secret)."""
    return f"fake-file-token.{dag_id}"
