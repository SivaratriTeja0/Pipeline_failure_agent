"""Task logic for the realistic ETL live test (local throwaway Airflow 2.10.5 + a Postgres "warehouse" in Docker).

Every failure is produced by the real system, not by raising a made-up exception:

- sales_daily_etl.load_daily_sales: on its first attempt an admin session terminates the task's warehouse session
  (what a failover or a DBA's pg_terminate_backend does), so psycopg2 raises the server's own "server closed the
  connection unexpectedly" on the pre-write ping. Nothing has been written yet (the [triage] marker says so). After
  a clear the attempt file exists and the load upserts the day's row.
- customer_dim_refresh.load_dim_customer: selects a column the upstream renamed; Postgres raises UndefinedColumn.
- finance_export.export_to_finance: asks Airflow for the connection ``finance_sftp``, which is not defined.
- inventory_snapshot.build_snapshot: the process receives SIGKILL, as the kernel's OOM killer would send it; Airflow
  logs "Task exited with return code -9". (The task sends the signal to itself, so the laptop's memory is never
  actually exhausted.)

Airflow imports (hooks) happen inside the functions, so this module imports without Airflow and is unit-tested.
"""

import logging
import os
import signal
from pathlib import Path
from typing import Any

from triage_marker import before_first_write, writing

log = logging.getLogger("airflow.task")
MARKER_DIR = Path("/tmp/etl_live")
WAREHOUSE_CONN = "warehouse_pg"
SALES_DAG = "sales_daily_etl"
LOAD_TASK = "load_daily_sales"


def _attempt_file(marker_dir: Path, dag_id: str, run_id: str) -> Path:
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in run_id)
    return marker_dir / dag_id / safe


def first_attempt(dag_id: str, run_id: str, marker_dir: Path = MARKER_DIR) -> bool:
    """True the first time this is asked for a DAG run (and records that it was asked)."""
    attempt = _attempt_file(marker_dir, dag_id, run_id)
    if attempt.exists():
        return False
    attempt.parent.mkdir(parents=True, exist_ok=True)
    attempt.write_text("first attempt", encoding="utf-8")
    return True


def load_has_failed(marker_dir: Path = MARKER_DIR) -> bool:
    """For the warehouse health check's sensor: True once load_daily_sales has had its first attempt."""
    folder = marker_dir / SALES_DAG
    return folder.is_dir() and any(folder.iterdir())


def _warehouse():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id=WAREHOUSE_CONN).get_conn()


# ----------------------------------------------------------------------------- sales_daily_etl


def extract_orders(ds: str) -> int:
    with _warehouse() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM staging.orders_raw WHERE order_date = %s", (ds,))
        count = cur.fetchone()[0]
    if count == 0:
        raise ValueError(f"no source orders for {ds}")
    log.info("extracted %s orders for %s", count, ds)
    return count


def transform_orders(ds: str) -> dict[str, Any]:
    with _warehouse() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*), coalesce(sum(amount_usd), 0) FROM staging.orders_raw WHERE order_date = %s",
                    (ds,))
        orders, revenue = cur.fetchone()
    daily = {"sale_date": ds, "orders": int(orders), "revenue_usd": str(revenue)}
    log.info("daily aggregate: %s", daily)
    return daily  # small; passed to the load through XCom


def load_daily_sales(ds: str, run_id: str, daily: dict[str, Any], marker_dir: Path = MARKER_DIR) -> str:
    before_first_write()  # nothing written yet: a failure before the write below is a safe, pre-write failure
    conn = _warehouse()
    try:
        if first_attempt(SALES_DAG, run_id, marker_dir):
            admin = _warehouse()
            with admin.cursor() as cur:  # a failover / DBA kill: the server ends the task's session
                cur.execute("SELECT pg_terminate_backend(%s)", (conn.get_backend_pid(),))
            admin.commit()
            admin.close()
        with conn.cursor() as cur:
            cur.execute("SELECT 1")  # pre-write ping: raises the server's own error if the session is gone
        with writing(), conn.cursor() as cur:
            cur.execute(
                "INSERT INTO analytics.daily_sales (sale_date, orders, revenue_usd) VALUES (%s, %s, %s) "
                "ON CONFLICT (sale_date) DO UPDATE SET orders = EXCLUDED.orders, "
                "revenue_usd = EXCLUDED.revenue_usd, loaded_at = now()",
                (daily["sale_date"], daily["orders"], daily["revenue_usd"]))
            conn.commit()
    finally:
        if not conn.closed:
            conn.close()
    return f"loaded {daily['orders']} orders for {ds}"


def validate_daily_sales(ds: str) -> str:
    """A data check: the loaded row must equal the source aggregate. Writes nothing; fails when the check fails."""
    with _warehouse() as conn, conn.cursor() as cur:
        cur.execute("SELECT orders, revenue_usd FROM analytics.daily_sales WHERE sale_date = %s", (ds,))
        row = cur.fetchone()
        cur.execute("SELECT count(*), coalesce(sum(amount_usd), 0) FROM staging.orders_raw WHERE order_date = %s",
                    (ds,))
        source = cur.fetchone()
    if row is None or tuple(row) != tuple(source):
        raise ValueError(f"data quality check failed for {ds}: loaded {row}, source {source}")
    return f"daily_sales for {ds} matches the source ({row[0]} orders)"


# ----------------------------------------------------------------------------- the other pipelines


def warehouse_ping() -> str:
    with _warehouse() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1")
    return "warehouse reachable"


def load_dim_customer() -> str:
    before_first_write()
    with _warehouse() as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO analytics.dim_customer (customer_id, full_name, email, country) "
            "SELECT customer_id, full_name, email, country FROM staging.customers_raw "
            "ON CONFLICT (customer_id) DO UPDATE SET full_name = EXCLUDED.full_name, email = EXCLUDED.email, "
            "country = EXCLUDED.country")
        conn.commit()
    return "dim_customer refreshed"


def export_to_finance(ds: str) -> str:
    from airflow.hooks.base import BaseHook

    sftp = BaseHook.get_connection("finance_sftp")  # not defined in this Airflow: raises AirflowNotFoundException
    return f"exported {ds} to {sftp.host}"


def build_snapshot(ds: str) -> str:
    log.info("building the inventory snapshot for %s (loading every SKU into memory)", ds)
    os.kill(os.getpid(), signal.SIGKILL)  # what the kernel's OOM killer sends; the task never returns
    return "unreachable"
