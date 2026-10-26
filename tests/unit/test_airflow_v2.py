"""Airflow 3.x (REST API v2) support in the read client and the action client, using response shapes captured
from a live apache/airflow:3.3.2 (docs/airflow_compat.md). The safety properties are the same as for v1: the read
client sends only GET; the action client sends only POST .../clearTaskInstances with the pinned body."""

import json

import httpx
import pytest

from actions.airflow_actions import AirflowActionClient, AirflowActionConfig, ClearTaskInstancesBody
from adapters.airflow.client import AirflowReadClient, AirflowReadConfig, ReadOnlyViolation, render_v2_log
from core.evidence.conventions import parse_marker_values
from core.evidence.normalizer import normalize

# The failing `load` task's log as Airflow 3.3.2 serves it (Accept: application/json), trimmed.
V2_LOG = {"content": [
    {"event": "::group::Log message source details"},
    {"event": "/opt/airflow/logs/dag_id=triage_live_test/run_id=r1/task_id=load/attempt=1.log"},
    {"event": "::endgroup::"},
    {"timestamp": "2026-10-12T12:36:02.146680Z", "event": "::group::Pre Execute", "level": "info", "logger": "task",
     "filename": "task_runner.py", "lineno": 2412},
    {"timestamp": "2026-10-12T12:36:02.280000Z", "event": "[triage] target_write=none_confirmed failure_stage=pre_write",
     "level": "info", "logger": "task.stdout"},
    {"timestamp": "2026-10-12T12:36:02.283773Z", "event": "Task failed with exception", "level": "error",
     "logger": "task", "filename": "task_runner.py", "lineno": 1676, "error_detail": [{
         "exc_type": "ConnectionResetError",
         "exc_value": "server closed the connection unexpectedly: Connection reset by peer",
         "exc_notes": [], "syntax_error": None, "is_cause": False, "is_group": False, "exceptions": [],
         "frames": [{"filename": "/opt/airflow/dags/triage_live_test.py", "lineno": 18, "name": "<lambda>"},
                    {"filename": "/opt/airflow/dags/live_test_logic.py", "lineno": 20, "name": "load"}]}]},
]}


def recording(handler):
    seen: list[httpx.Request] = []

    def transport(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    return httpx.Client(base_url="http://airflow", transport=httpx.MockTransport(transport)), seen


def test_v2_log_renders_to_the_classic_text_shape():
    text = render_v2_log(V2_LOG)
    assert "[2026-10-12T12:36:02.283773Z] {task_runner.py:1676} ERROR - Task failed with exception" in text
    assert 'File "/opt/airflow/dags/live_test_logic.py", line 20, in load' in text
    assert "ConnectionResetError: server closed the connection unexpectedly: Connection reset by peer" in text
    assert parse_marker_values(text) == {"target_write": ["none_confirmed"], "failure_stage": ["pre_write"]}
    assert "NETWORK_CONNECTIVITY_FAILURE" in {m.normalized_signal for m in normalize(text)}


@pytest.mark.parametrize("bad", [None, [], {"content": "x"}, {"no": "content"}])
def test_a_payload_that_is_not_the_v2_shape_is_refused(bad):
    with pytest.raises(ValueError):
        render_v2_log(bad)


def test_v2_read_client_uses_monitor_health_and_json_logs_and_stays_get_only():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v2/monitor/health":
            return httpx.Response(200, json={"metadatabase": {"status": "healthy"},
                                             "scheduler": {"status": "healthy", "latest_scheduler_heartbeat": None},
                                             "triggerer": {"status": "healthy"}, "dag_processor": {"status": "healthy"}})
        if request.url.path.endswith("/logs/1"):
            if request.headers["accept"] != "application/json":
                return httpx.Response(406, json={"detail": "Only application/json or application/x-ndjson"})
            return httpx.Response(200, json=V2_LOG)
        return httpx.Response(404, json={})

    http, seen = recording(handler)
    client = AirflowReadClient(AirflowReadConfig(base_url="http://airflow", api_version="v2", token="t"), http=http)
    assert client.health().scheduler.status == "healthy"
    log = client.get_task_log("triage_live_test", "r1", "load", 1)
    assert "Connection reset by peer" in log.text and not log.truncated
    assert [r.url.path for r in seen] == ["/api/v2/monitor/health",
                                          "/api/v2/dags/triage_live_test/dagRuns/r1/taskInstances/load/logs/1"]
    assert {r.method for r in seen} == {"GET"}
    with pytest.raises(ReadOnlyViolation):
        http.post("/api/v2/dags/triage_live_test/clearTaskInstances", json={})


def test_v2_log_is_bounded_keeping_the_tail():
    http, _ = recording(lambda r: httpx.Response(200, json=V2_LOG))
    client = AirflowReadClient(AirflowReadConfig(base_url="http://airflow", api_version="v2", max_log_bytes=120),
                               http=http)
    log = client.get_task_log("d", "r", "load", 1)
    assert log.truncated and log.text.endswith("Connection reset by peer\n") and len(log.text.encode()) <= 120


def test_v2_action_client_sends_only_the_pinned_clear_body_to_the_v2_path():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"task_instances": [], "total_entries": 0})

    http, seen = recording(handler)
    client = AirflowActionClient(AirflowActionConfig(base_url="http://airflow", api_version="v2", token="t"), http=http)
    client.clear_task_instances("triage_live_test",
                                ClearTaskInstancesBody(dry_run=True, dag_run_id="r1", task_ids=["load", "publish"]))
    assert [(r.method, r.url.path) for r in seen] == [("POST", "/api/v2/dags/triage_live_test/clearTaskInstances")]
    assert json.loads(seen[0].content) == {
        "dry_run": True, "dag_run_id": "r1", "task_ids": ["load", "publish"], "only_failed": True,
        "only_running": False, "include_upstream": False, "include_downstream": False, "include_future": False,
        "include_past": False, "reset_dag_runs": True}
    for method, path in (("POST", "/api/v2/dags/triage_live_test/dagRuns"), ("DELETE", "/api/v2/dags/x/dagRuns/r1"),
                         ("PATCH", "/api/v2/dags/x"), ("POST", "/api/v3/dags/x/clearTaskInstances"),
                         ("POST", "/api/v1/dags/x/clearTaskInstances")):  # a v2 client never speaks v1
        with pytest.raises(Exception):
            http.request(method, path, json={})
    assert len(seen) == 1


def test_connect_flow_accepts_v2_and_still_refuses_unverified_versions():
    from tests.integration.test_guided_fix import KEY, public
    from tests.api_helpers import build_api

    api = build_api(env={"SECRETS_ENCRYPTION_KEY": KEY, "CREDENTIAL_ENV_READ_NAMES": "AF3_READ_TOKEN",
                         "AF3_READ_TOKEN": "af3-read-token-example"},
                    url_resolver=public)
    # Connect checks the credentials with GETs (read_check), and detects Airflow 2 or 3 from them: they reach an
    # in-process Airflow 3 (REST API v2 only; /api/v1 is 404, as on a real Airflow 3), never the network
    def airflow_3(request: httpx.Request) -> httpx.Response:
        p = request.url.path
        if p == "/api/v2/version":
            return httpx.Response(200, json={"version": "3.3.2"})
        if p == "/api/v2/monitor/health":
            return httpx.Response(200, json={"metadatabase": {"status": "healthy"}, "scheduler": {"status": "healthy"}})
        if p == "/api/v2/dags":
            return httpx.Response(200, json={"dags": [{"dag_id": "sales_etl"}], "total_entries": 1})
        return httpx.Response(404, json={"detail": "Not Found"})
    api.container.connections._transport = httpx.MockTransport(airflow_3)
    base = {"name": "Airflow 3", "base_url": "https://airflow3.example", "environment": "production",
            "username": None, "password": None, "token": "env:AF3_READ_TOKEN"}
    created = api.post("/airflow-connections", who="human-engineer", json={**base, "api_version": "v2"})
    assert created.status_code == 201 and created.json()["api_version"] == "v2", created.text
    refused = api.post("/airflow-connections", who="human-engineer", json={**base, "api_version": "v3"})
    assert refused.status_code in (400, 422) and "not supported" in refused.text


def test_v1_action_client_refuses_the_v2_clear_path():
    http, seen = recording(lambda r: httpx.Response(200, json={"task_instances": []}))
    AirflowActionClient(AirflowActionConfig(base_url="http://airflow", api_version="v1", token="t"), http=http)
    with pytest.raises(Exception):
        http.post("/api/v2/dags/x/clearTaskInstances", json={})
    assert seen == []
