"""The realistic ETL live-test kit (demo/live_test/etl, run_etl_live.py): its checks, result files and DAG logic.
No Docker needed: the live run itself is demo/live_test/run_etl_live.py."""

import importlib.util
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

from demo.live_test import run_etl_live as kit

REPO = Path(__file__).resolve().parents[2]
ETL = REPO / "demo/live_test/etl"
RUN = "scheduled__2026-01-01T00:00:00+00:00"


# ---------------------------------------------------------------- result files and the "no steps" outcome


def test_each_run_writes_its_own_timestamped_result_file():
    first = kit.result_path("interactive", datetime(2026, 10, 21, 5, 24, 18, tzinfo=timezone.utc))
    second = kit.result_path("interactive", datetime(2026, 10, 21, 6, 1, 2, tzinfo=timezone.utc))
    assert first.name == "etl-interactive-airflow-2.10.5-20261021T052418Z.json"
    assert first != second and first.parent == REPO / "demo/live_test/results"
    assert kit.result_path("scripted", datetime(2026, 10, 21, tzinfo=timezone.utc)).name.startswith(
        "etl-scripted-airflow-2.10.5-")


def test_a_session_with_no_agent_request_says_no_steps_were_done():
    name, ok, detail = kit.steps_check([])
    assert ok is False and "no steps were done in this session" in detail
    assert kit.steps_check([{"method": "GET", "path": "/api/v1/dags"}])[1] is True


# ---------------------------------------------------------------- failure and clear checks (pure)


def ti(state, start=None, end=None):
    return {"state": state, "try_number": 1, "start_date": start, "end_date": end}


DESIGNED = {
    kit.SALES: {"state": "failed", "tis": {"extract_orders": ti("success"), "transform_orders": ti("success"),
                                           "load_daily_sales": ti("failed", end="2026-10-21T04:33:40+00:00"),
                                           "validate_daily_sales": ti("upstream_failed")}},
    kit.HEALTH: {"state": "success", "tis": {"warehouse_ping": ti("success", start="2026-10-21T04:33:49+00:00")}},
    kit.CUSTOMER: {"state": "failed", "tis": {"load_dim_customer": ti("failed")}},
    kit.FINANCE: {"state": "failed", "tis": {"export_to_finance": ti("failed")}},
    kit.INVENTORY: {"state": "failed", "tis": {"build_snapshot": ti("failed")}},
}


def test_failure_checks_pass_when_every_pipeline_failed_as_designed():
    assert all(ok for _, ok, _ in kit.failure_checks(DESIGNED))


def test_a_ping_before_the_load_failed_is_not_cause_cleared_evidence():
    early = {**DESIGNED, kit.HEALTH: {"state": "success", "tis": {
        "warehouse_ping": ti("success", start="2026-10-21T04:30:00+00:00")}}}
    failed = [name for name, ok, _ in kit.failure_checks(early) if not ok]
    assert failed == ["the warehouse ping started after the load failed (INFERRED cause-cleared evidence)"]


def clear(dag=kit.SALES, tasks=kit.CLEARED, user="triage_writer", dry_run=False):
    return {"method": "POST", "path": f"/api/v1/dags/{dag}/clearTaskInstances", "status": 200, "user": user,
            "request": {"dry_run": dry_run, "dag_run_id": RUN, "task_ids": list(tasks), "only_failed": True}}


BEFORE = {f"{kit.SALES}/{RUN}/{t}": {"state": "failed", "try_number": 1} for t in kit.CLEARED}
AFTER = {k: {"state": "success", "try_number": 2} for k in BEFORE}


def test_clear_checks_pass_for_exactly_the_approved_clear():
    log = [{"method": "GET", "path": "/api/v1/dags", "user": "triage_reader"}, clear(dry_run=True), clear()]
    assert all(ok for _, ok, _ in kit.clear_checks(log, BEFORE, AFTER, RUN, "triage_reader", "triage_writer"))


@pytest.mark.parametrize("log", [
    [clear(), clear(dag=kit.CUSTOMER, tasks=("load_dim_customer",))],                  # a second real clear
    [clear(tasks=("load_daily_sales",))],                                              # a different task set
    [clear(), {"method": "POST", "path": "/api/v1/dags/x/dagRuns", "user": "triage_reader"}],  # reader wrote
])
def test_clear_checks_fail_on_anything_beyond_the_approved_clear(log):
    assert not all(ok for _, ok, _ in kit.clear_checks(log, BEFORE, AFTER, RUN, "triage_reader", "triage_writer"))


# ---------------------------------------------------------------- the kit's files


def test_the_stack_is_local_only_and_the_warehouse_has_no_host_port():
    compose = (ETL / "docker-compose.etl.yml").read_text(encoding="utf-8")
    assert '"127.0.0.1:8080:8080"' in compose
    warehouse = compose.split("  airflow:", 1)[0]
    assert "ports:" not in warehouse
    assert "../../../dag_helpers/triage_marker.py:/opt/airflow/dags/triage_marker.py:ro" in compose


def test_the_warehouse_password_is_generated_per_run_never_written_in_the_compose_file():
    compose = (ETL / "docker-compose.etl.yml").read_text(encoding="utf-8")
    assert 'POSTGRES_PASSWORD: "${ETL_WAREHOUSE_PASSWORD:?' in compose
    assert 'AIRFLOW_CONN_WAREHOUSE_PG: "${ETL_WAREHOUSE_CONN:?' in compose
    assert "postgresql://" not in compose
    env = kit.warehouse_env()
    password = env["ETL_WAREHOUSE_PASSWORD"]
    assert len(password) >= 24 and password not in compose
    assert env["ETL_WAREHOUSE_CONN"] == f"postgresql://etl:{password}@warehouse:5432/warehouse"
    assert kit.warehouse_env()["ETL_WAREHOUSE_PASSWORD"] != password


@pytest.fixture
def logic(monkeypatch):
    """etl_logic as Airflow imports it: the DAGs folder and the mounted marker helper on the path."""
    monkeypatch.syspath_prepend(str(ETL / "dags"))
    monkeypatch.syspath_prepend(str(REPO / "dag_helpers"))
    monkeypatch.delitem(sys.modules, "triage_marker", raising=False)
    spec = importlib.util.spec_from_file_location("etl_logic", ETL / "dags/etl_logic.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_first_attempt_is_recorded_once_per_run(logic, tmp_path):
    assert logic.load_has_failed(tmp_path) is False
    assert logic.first_attempt(logic.SALES_DAG, RUN, tmp_path) is True
    assert logic.first_attempt(logic.SALES_DAG, RUN, tmp_path) is False
    assert logic.load_has_failed(tmp_path) is True


def test_the_load_logs_its_marker_through_the_helper_and_upserts():
    source = (ETL / "dags/etl_logic.py").read_text(encoding="utf-8")
    assert "from triage_marker import before_first_write, writing" in source
    assert "target_write=" not in source  # no hand-written marker line: only the helper logs it
    assert "ON CONFLICT (sale_date) DO UPDATE" in source  # re-running the day gives the same final row
