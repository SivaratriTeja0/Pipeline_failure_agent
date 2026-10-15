"""The optional live-test kit: its safety guards and the throwaway DAG's fail-once logic (no Docker needed)."""

import importlib.util
import logging
import sys
from pathlib import Path

import pytest

from core.evidence.conventions import parse_markers
from demo.live_test.run_live_hero import Refused, check_environment

REPO = Path(__file__).resolve().parents[2]
LIVE = {"AIRFLOW_API_BASE_URL": "http://localhost:8080", "AIRFLOW_READ_USERNAME": "triage_reader",
        "AIRFLOW_READ_PASSWORD": "r", "AIRFLOW_WRITE_USERNAME": "triage_writer", "AIRFLOW_WRITE_PASSWORD": "w",
        "HEALING_ENABLED": "true", "HEALING_EXECUTION_MODE": "LIVE", "DEMO_MODE": "false", "AUTH_PROVIDER": "token"}


def test_live_runner_accepts_only_a_fully_configured_local_live_setup():
    assert check_environment(LIVE).healing_execution_mode.value == "LIVE"


@pytest.mark.parametrize("override", [
    {"AIRFLOW_API_BASE_URL": "https://airflow.prod.example.com"},
    {"AIRFLOW_API_BASE_URL": ""},
    {"AIRFLOW_WRITE_PASSWORD": ""},
    {"AIRFLOW_WRITE_USERNAME": "triage_reader"},
    {"HEALING_EXECUTION_MODE": "DRY_RUN"},
    {"AUTH_PROVIDER": "demo"},
    {"HEALING_ENABLED": "false"},
])
def test_live_runner_refuses_unsafe_or_incomplete_setups(override):
    with pytest.raises(Refused):
        check_environment({**LIVE, **override})


DAGS = REPO / "demo/live_test/dags"


@pytest.fixture
def _logic(monkeypatch):
    """Load the DAG logic as Airflow does: with the DAGs folder on the path (so ``import triage_marker`` resolves to
    the copy in that folder)."""
    monkeypatch.syspath_prepend(str(DAGS))
    monkeypatch.delitem(sys.modules, "triage_marker", raising=False)

    def load():
        spec = importlib.util.spec_from_file_location("live_test_logic", DAGS / "live_test_logic.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    return load


def test_live_dag_fails_once_with_a_connection_reset_then_succeeds(_logic, tmp_path, caplog):
    logic = _logic()
    with caplog.at_level(logging.INFO, logger="airflow.task"):
        with pytest.raises(ConnectionResetError, match="Connection reset by peer"):
            logic.load("manual__2026-10-09T10:00:00+00:00", marker_dir=tmp_path)
    first_attempt = [r for r in caplog.records if r.name == "airflow.task"]
    assert parse_markers(first_attempt[0].getMessage()) == {"target_write": "none_confirmed",
                                                            "failure_stage": "pre_write"}
    assert logic.load("manual__2026-10-09T10:00:00+00:00", marker_dir=tmp_path) == "loaded"


def test_live_hero_dag_logs_its_marker_through_the_copied_helper_not_a_literal_line():
    """A1: the hero DAG shows the helper working in a real task log, as a DAG author would use it."""
    copy = DAGS / "triage_marker.py"
    assert copy.read_bytes() == (REPO / "dag_helpers/triage_marker.py").read_bytes(), \
        "demo/live_test/dags/triage_marker.py must be an exact copy of dag_helpers/triage_marker.py"
    logic = (DAGS / "live_test_logic.py").read_text(encoding="utf-8")
    assert "from triage_marker import before_first_write" in logic and "before_first_write()" in logic
    assert "[triage]" not in logic  # no hand-written marker line


def test_live_probe_dag_runs_in_the_same_pool_as_the_failing_task():
    probe = (REPO / "demo/live_test/dags/triage_live_probe.py").read_text(encoding="utf-8")
    hero = (REPO / "demo/live_test/dags/triage_live_test.py").read_text(encoding="utf-8")
    assert 'pool="default_pool"' in probe and "raise" not in probe
    assert "pool=" not in hero  # load uses Airflow's default pool, default_pool


def test_live_kit_pins_versions_and_never_uses_admin_for_the_agent():
    compose = (REPO / "demo/live_test/docker-compose.yml").read_text(encoding="utf-8")
    assert "apache/airflow:2.10.5" in compose and "basic_auth" in compose
    setup = (REPO / "demo/live_test/setup_users.sh").read_text(encoding="utf-8")
    assert "--role Viewer --username triage_reader" in setup and "--role TriageClear --username triage_writer" in setup
    assert "Admin" not in setup
    # Airflow 2.10 maps clearTaskInstances to edit on DAG Runs AND Task Instances (found in the live run).
    assert 'add-perms TriageClear -a can_edit -r "DAGs" "DAG Runs" "Task Instances"' in setup


RUN = "scheduled__2026-01-01T00:00:00+00:00"  # every @once DAG in the kit gets this same run id


def test_probe_sensor_sees_the_failure_only_after_both_loads_failed(_logic, tmp_path):
    """The probe's later success in the pool is the cause-cleared evidence for the hero AND the declared DAG, so it
    must start only after both load tasks have failed."""
    logic = _logic()
    assert logic.load_has_failed(tmp_path / "nothing-yet") is False
    with pytest.raises(ConnectionResetError):
        logic.load(RUN, marker_dir=tmp_path)
    assert logic.load_has_failed(tmp_path) is False  # the declared DAG has not failed yet
    with pytest.raises(ConnectionResetError):
        logic.load(RUN, dag_id=logic.DECLARED_DAG, marker=False, marker_dir=tmp_path)
    assert logic.load_has_failed(tmp_path) is True


def test_fail_once_is_kept_per_dag_although_the_run_ids_are_equal(_logic, tmp_path):
    logic = _logic()
    with pytest.raises(ConnectionResetError):
        logic.load(RUN, marker_dir=tmp_path)
    with pytest.raises(ConnectionResetError):  # the hero's first failure must not let the declared DAG pass
        logic.load(RUN, dag_id=logic.DECLARED_DAG, marker=False, marker_dir=tmp_path)
    assert logic.load(RUN, dag_id=logic.DECLARED_DAG, marker=False, marker_dir=tmp_path) == "loaded"


def test_declared_dag_load_fails_once_and_logs_no_rerun_safety_marker(_logic, tmp_path, caplog):
    """A3: without a marker the failed attempt's write state is UNKNOWN, so R8 blocks it until an owner declaration
    (SPEC F1)."""
    logic = _logic()
    with caplog.at_level(logging.DEBUG):
        with pytest.raises(ConnectionResetError, match="Connection reset by peer"):
            logic.load(RUN, dag_id=logic.DECLARED_DAG, marker=False, marker_dir=tmp_path)
    assert not [r for r in caplog.records if parse_markers(r.getMessage())]


def test_declared_dag_is_the_hero_without_the_marker():
    dag = (DAGS / "triage_live_declared.py").read_text(encoding="utf-8")
    assert 'dag_id="triage_live_declared"' in dag and 'schedule="@once"' in dag
    assert "extract >> load_task >> publish" in dag and "pool=" not in dag  # default_pool, like the hero
    assert "marker=False" in dag and "DECLARED_DAG" in dag


def test_probe_sensor_never_holds_an_executor_slot_while_waiting():
    probe = (REPO / "demo/live_test/dags/triage_live_probe.py").read_text(encoding="utf-8")
    assert 'mode="reschedule"' in probe and "PythonSensor(" in probe


def test_live_dags_are_started_by_the_scheduler_and_never_triggered_by_code():
    for name in ("triage_live_test.py", "triage_live_probe.py", "triage_live_declared.py", "triage_live_upstream.py",
                 "triage_live_downstream.py"):
        assert 'schedule="@once"' in (REPO / "demo/live_test/dags" / name).read_text(encoding="utf-8")
    import inspect

    from demo.live_test.run_hero_live import AirflowOps

    # The operator's direct Airflow access only reads (plus obtaining Airflow 3 JWTs from /auth/token).
    ops = inspect.getsource(AirflowOps).replace('httpx.post(f"{AIRFLOW}/auth/token"', "")
    for verb in (".post(", ".patch(", ".put(", ".delete(", ".request("):
        assert verb not in ops, verb


# ----------------------------------------------------------------------------- A2: the upstream / sensor DAG pair


def test_upstream_export_fails_once_then_succeeds_on_its_own_retry(_logic, tmp_path):
    logic = _logic()
    with pytest.raises(RuntimeError, match="not ready"):
        logic.export(RUN, marker_dir=tmp_path)
    assert logic.export(RUN, marker_dir=tmp_path) == "exported"
    assert logic.load_has_failed(tmp_path) is False  # the probe waits for the two loads only


def test_upstream_dag_retries_export_automatically_after_the_sensor_has_timed_out(_logic):
    """The sensor must time out before the upstream can succeed: the retry delay is at least three times the sensor
    timeout, so the sensor only misses if it starts more than (delay - timeout) after export's first failure."""
    logic = _logic()
    assert logic.UPSTREAM_RETRY_DELAY_SECONDS >= 3 * logic.SENSOR_TIMEOUT_SECONDS
    dag = (DAGS / "triage_live_upstream.py").read_text(encoding="utf-8")
    assert 'dag_id="triage_live_upstream"' in dag and 'task_id="export"' in dag
    assert "retries=1" in dag and "retry_delay=timedelta(seconds=UPSTREAM_RETRY_DELAY_SECONDS)" in dag


def test_downstream_sensor_waits_for_the_upstream_dag_for_the_same_date_and_times_out():
    dag = (DAGS / "triage_live_downstream.py").read_text(encoding="utf-8")
    assert 'dag_id="triage_live_downstream"' in dag
    assert "ExternalTaskSensor(" in dag and 'task_id="wait_for_upstream"' in dag
    assert 'external_dag_id="triage_live_upstream"' in dag and "external_task_id=None" in dag  # the whole DAG run
    assert "execution_delta" not in dag and "execution_date_fn" not in dag  # same logical date (both @once)
    # poke mode: the sensor holds Airflow 2's only executor slot, so nothing (not the upstream retry) runs while it
    # waits, and its duration is the full wait. A high priority weight starts it early.
    assert 'mode="poke"' in dag and "timeout=SENSOR_TIMEOUT_SECONDS" in dag and "priority_weight=" in dag
    assert "retries\": 0" in dag and "wait >> report" in dag


def test_sensor_pair_shares_the_hero_start_date_so_logical_dates_match():
    for name in ("triage_live_upstream.py", "triage_live_downstream.py"):
        text = (DAGS / name).read_text(encoding="utf-8")
        assert "start_date=datetime(2026, 1, 1)" in text and 'schedule="@once"' in text, name
