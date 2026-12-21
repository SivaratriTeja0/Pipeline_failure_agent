"""SPEC Z11 (I34): automatic registration, continuous monitoring and suggested answers.

Automatic registration registers only DAGs not registered anywhere, with every answer unknown and healing off,
as SYSTEM, reading only. The poller sends one cross-DAG read per connection per sweep and passes only failed runs to
intake. Suggestions come from a fixed operator table and count only when a person saves them."""

import copy
import time

import pytest
from fastapi.testclient import TestClient

from api.auto_register import AutoRegistrar
from api.poller import FailurePoller
from api.routes import create_app
from core.config import Settings
from core.models.enums import AuditEventType
from core.onboarding import SQL_CHECK_OPERATORS, UNKNOWN_ANSWERS, answer_defaults, suggest_answers
from core.models.guided import TaskAnswers
from tests.api_helpers import IMPORT_ANSWER, build_api as _build_api
from tests.integration.test_guided_fix import KEY

CROSS_DAG = "/api/v1/dags/~/dagRuns/~/taskInstances"
FAILED_RUN = "scheduled__2026-10-08T00:00:00+00:00"


def build_api(env: dict | None = None):
    return _build_api(env={"SECRETS_ENCRYPTION_KEY": KEY, **(env or {})})


def connect(api, name: str = "Demo Airflow") -> str:
    created = api.post("/airflow-connections", who="human-engineer", json={
        "name": name, "base_url": "http://fake-airflow", "environment": "development",
        "username": "reader", "password": "reader-password-example"})  # check-no-secrets: allow (fake test data)
    assert created.status_code == 201, created.text
    return created.json()["connection_id"]


def gets_only(api, since: int) -> bool:
    return all(r.method == "GET" for r in api.state.request_log[since:])


def auto_registered(api, pipeline_id: str) -> list:
    return [e for e in api.container.audit.events(f"pipeline:{pipeline_id}")
            if e.event_type is AuditEventType.PIPELINE_REGISTERED and e.payload.get("auto_registered")]


# ---------------------------------------------------------------- Z11.1 automatic registration


def test_I34_auto_registration_registers_unregistered_dags_unknown_healing_off_as_system_reading_only():
    api = build_api()
    cid = connect(api)
    mark, sent = len(api.state.request_log), len(api.console.sent)
    result = AutoRegistrar(api.container, 60).sweep_connection(cid)

    assert sorted(result["registered"]) == ["inventory_sync", "sales_etl"]
    for pipeline_id in ("inventory_sync", "sales_etl"):
        reg = api.container.repo.get_pipeline(pipeline_id)
        assert reg.connection_id == cid and reg.environment == "development"
        assert reg.healing_enabled is False and reg.allowed_actions == [] and reg.approver_ids == []
        for policy in reg.task_policies.values():  # every answer unknown: rerun safety stays UNKNOWN
            assert policy.idempotent is None and policy.write_mode.value == "unknown"
            assert policy.state_mechanism.value == "unknown" and policy.concurrency_behavior == "unknown"
        [event] = auto_registered(api, pipeline_id)
        assert event.actor == "SYSTEM" and event.payload["healing_enabled"] is False
    assert gets_only(api, mark) and api.state.mutating_requests() == []
    assert len(api.console.sent) == sent  # no notice (SPEC Part Q: importing sends none either)
    again = AutoRegistrar(api.container, 60).sweep_connection(cid)
    assert again["registered"] == []  # nothing registered twice


def test_I34_auto_registration_never_changes_an_existing_registration_or_takes_another_connections_dag():
    api = build_api()
    first = connect(api, "First")
    answered = api.post(f"/airflow-connections/{first}/pipelines", who="human-engineer", json={
        "pipeline_id": "sales_etl", "answers": {t: IMPORT_ANSWER for t in ("extract", "load", "publish")}})
    assert answered.status_code == 201, answered.text
    before = api.container.repo.get_pipeline("sales_etl").model_dump()

    AutoRegistrar(api.container, 60).sweep_connection(first)
    assert api.container.repo.get_pipeline("sales_etl").model_dump() == before  # the person's answers stay

    second = connect(api, "Second")
    result = AutoRegistrar(api.container, 60).sweep_connection(second)
    assert "sales_etl" in result["registered_elsewhere"] and "sales_etl" not in result["registered"]
    assert api.container.repo.get_pipeline("sales_etl").model_dump() == before  # A8: never taken over
    assert auto_registered(api, "sales_etl") == []


def test_I34_auto_registration_is_off_with_the_setting_and_runs_when_a_connection_is_saved_when_on():
    off = Settings.from_env({"AUTO_REGISTER_PIPELINES": "false"})
    assert off.auto_register_pipelines is False
    defaults = Settings.from_env({})
    assert defaults.auto_register_pipelines and defaults.poller_enabled and defaults.auto_register_minutes == 60

    quiet = {"POLLER_ENABLED": "false", "WAIT_RECHECK_MINUTES": "0", "AUTO_REGISTER_MINUTES": "0"}
    for enabled in (False, True):
        api = build_api(env={**quiet, "AUTO_REGISTER_PIPELINES": str(enabled).lower()})
        with TestClient(create_app(api.container, start_background=True)) as client:
            api.client = client
            assert (api.container.auto_registrar is not None) is enabled
            connect(api)
            deadline = time.monotonic() + 10
            while enabled and api.container.repo.get_pipeline("sales_etl") is None and time.monotonic() < deadline:
                time.sleep(0.05)
            assert (api.container.repo.get_pipeline("sales_etl") is not None) is enabled
        assert api.container.auto_registrar is None  # stopped with the app


# ---------------------------------------------------------------- Z11.2 continuous monitoring


def monitored(env: dict | None = None):
    api = build_api(env=env)
    cid = connect(api)
    AutoRegistrar(api.container, 60).sweep_connection(cid)
    return api, cid


def test_I34_poller_sends_one_cross_dag_read_per_connection_and_never_a_second_incident():
    api, cid = monitored()
    poller = FailurePoller(api.container)
    first = poller.poll_once()
    assert [o["deduplicated"] for o in first] == [None] and first[0]["incident_id"]
    status = poller.status[cid]
    assert status["incidents_opened"] == 1 and status["runs_read"] == 1 and status["error"] is None

    mark = len(api.state.request_log)
    second = poller.poll_once()
    requests = api.state.request_log[mark:]
    assert second == []  # already handled: not even the run is read again
    assert [(r.method, r.path) for r in requests] == [("GET", CROSS_DAG)]
    assert "state=failed" in requests[0].query
    assert len(api.get("/incidents").json()) == 1 and api.state.mutating_requests() == []


def test_I34_poller_passes_only_failed_runs_to_intake_and_reads_a_running_one_again():
    api, cid = monitored()
    run = api.state.dag_run("sales_etl", FAILED_RUN)
    run["state"] = "running"  # a failed task in a run still going: not triaged yet
    poller = FailurePoller(api.container)
    assert poller.poll_once() == []
    assert poller.status[cid]["runs_read"] == 1 and api.get("/incidents").json() == []
    run["state"] = "failed"
    assert [o["deduplicated"] for o in poller.poll_once()] == [None]


def test_I34_poller_considers_only_this_connections_pipelines_and_respects_the_run_cap():
    api, cid = monitored(env={"POLL_MAX_NEW_RUNS": "1"})
    template_run = api.state.dag_run("sales_etl", FAILED_RUN)
    template_ti = next(t for t in api.state.task_instances if t["state"] == "failed")
    second_run = {**copy.deepcopy(template_run), "dag_run_id": "manual__2026-10-08T12:00:00+00:00"}
    api.state.dag_runs.append(second_run)
    api.state.task_instances.append({**copy.deepcopy(template_ti), "dag_run_id": second_run["dag_run_id"]})
    stranger = {**copy.deepcopy(template_ti), "dag_id": "not_registered_dag", "dag_run_id": "manual__x"}
    api.state.task_instances.append(stranger)  # a DAG this deployment never registered: ignored

    poller = FailurePoller(api.container)
    first = poller.poll_once()
    assert len(first) == 1 and poller.status[cid]["runs_waiting"] == 1  # the cap: one run now, one next sweep
    second = poller.poll_once()
    assert len(second) == 1 and second[0]["incident_id"] != first[0]["incident_id"]
    assert not any("not_registered_dag" in r.path for r in api.state.request_log)
    assert api.state.mutating_requests() == []


def test_I34_one_unreadable_connection_never_stops_the_sweep_and_its_reason_is_fixed_text():
    api, cid = monitored()
    poller = FailurePoller(api.container)
    original = api.container.connections.runtime(cid).adapter.failed_tasks_since

    def broken(since):
        from adapters.base.interfaces import AdapterError
        raise AdapterError("Airflow said: <html>secret body</html>")

    api.container.connections.runtime(cid).adapter.failed_tasks_since = broken
    assert poller.poll_once() == []
    assert poller.status[cid]["error"] == "Airflow could not be read"
    watch = api.get("/monitoring").json()
    assert "secret body" not in str(watch) and watch["poller"]["enabled"] is True
    api.container.connections.runtime(cid).adapter.failed_tasks_since = original
    assert len(poller.poll_once()) == 1


def test_monitoring_needs_sign_in_and_shows_both_switches():
    api = build_api()
    assert api.get("/monitoring", who=None).status_code == 401
    body = api.get("/monitoring", who="human-viewer").json()
    assert body["poller"]["interval_seconds"] == 60 and body["poller"]["lookback_hours"] == 24
    assert body["poller"]["max_new_runs"] == 20 and body["auto_register"]["enabled"] is True
    assert body["poller"]["running"] is False  # this test app runs no background sweepers


def test_limits_list_the_poller_and_automatic_registration():
    api = build_api(env={"POLLER_ENABLED": "false"})
    rows = {r["key"]: r for r in api.get("/limits").json()["limits"]}
    assert rows["failure_poller"]["value"] == "off"
    assert rows["auto_register"]["value"].startswith("every 60 minutes")


# ---------------------------------------------------------------- Z11.3 suggested answers


@pytest.mark.parametrize("operator", ["ExternalTaskSensor", "S3KeySensor", "EmptyOperator", *sorted(SQL_CHECK_OPERATORS)])
def test_I34_reads_only_operators_get_a_suggestion_never_for_overlap(operator):
    answers, reason = suggest_answers(operator)
    assert answers == {"writes": "none", "repeat_safe": "yes", "state": "none"} and "overlap" not in answers
    assert reason == f"suggested from the operator {operator}; confirm only if true"


@pytest.mark.parametrize("operator", [None, "", "PythonOperator", "BashOperator", "SQLExecuteQueryOperator",
                                      "SensorOperatorWrapper", "My Sensor", "x.Sensor"])
def test_I34_other_operators_get_no_suggestion(operator):
    assert suggest_answers(operator) is None


def test_I34_a_saved_answer_always_wins_over_a_suggestion():
    saved = TaskAnswers(writes="append", repeat_safe="dont_know", state="watermark", overlap="not_allowed")
    answers, fields, reason = answer_defaults(saved, "ExternalTaskSensor")
    assert answers == {"writes": "append", "repeat_safe": "yes", "state": "watermark", "overlap": "not_allowed"}
    assert fields == ["repeat_safe"] and reason
    assert answer_defaults(None, "PythonOperator") == (UNKNOWN_ANSWERS.model_dump(), [], None)


def test_I34_suggestions_are_shown_never_saved_and_audited_only_when_a_person_saves():
    api = build_api()
    dag = api.state.dag("inventory_sync")
    dag["tasks"][0]["class_ref"] = {"class_name": "ExternalTaskSensor", "module_path": "airflow.sensors"}
    cid = connect(api)
    AutoRegistrar(api.container, 60).sweep_connection(cid)

    listed = {d["pipeline_id"]: d for d in api.get(f"/airflow-connections/{cid}/dags").json()["dags"]}
    [task] = listed["inventory_sync"]["tasks"]
    assert task["suggested"] == ["writes", "repeat_safe", "state"] and task["answers"]["overlap"] == "dont_know"
    assert "ExternalTaskSensor" in task["reason"]
    assert all(not t["suggested"] for t in listed["sales_etl"]["tasks"])  # PythonOperator: no suggestion
    policy = api.container.repo.get_pipeline("inventory_sync").task_policies["sync"]
    assert policy.idempotent is None  # shown, not saved: rerun safety unchanged

    saved = api.post(f"/airflow-connections/{cid}/pipelines", who="human-engineer", json={
        "pipeline_id": "inventory_sync", "answers": {"sync": {**task["answers"], "overlap": "allowed"}}})
    assert saved.status_code == 201, saved.text
    assert api.container.repo.get_pipeline("inventory_sync").task_policies["sync"].idempotent is True
    events = [e for e in api.container.audit.events("pipeline:inventory_sync")
              if e.event_type is AuditEventType.PIPELINE_REGISTERED and e.payload.get("onboarding")]
    assert events[-1].payload["answers_matching_suggestion"] == {"sync": ["writes", "repeat_safe", "state"]}
    assert events[-1].actor != "SYSTEM"
