"""Contract tests against responses RECORDED from live Airflow 2.10.5 (API v1) and 3.3.2 (API v2) by
demo/live_test/run_hero_live.py (Phase 8, Y4). The read and action clients are replayed against exactly the
requests the agent made (path and query from each manifest) and must parse exactly what Airflow returned.

The authored fixtures in fixtures/airflow_v1/ remain only for mapped task instances (map_index), which the live
throwaway DAG does not exercise; they are labeled as authored."""

import json
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs

import httpx
import pytest

from actions.airflow_actions import AirflowActionClient, AirflowActionConfig, ClearTaskInstancesBody
from adapters.airflow.client import AirflowReadClient, AirflowReadConfig
from adapters.airflow.schemas import (
    TASK_STATES,
    AirflowDagCollection,
    AirflowDagDetail,
    AirflowDagRun,
    AirflowDagRunCollection,
    AirflowTaskCollection,
    AirflowTaskInstanceCollection,
    HealthInfo,
    VersionInfo,
)
from core.evidence.conventions import parse_marker_values

FIXTURES = Path(__file__).parent / "fixtures"
RECORDED = {"2.10.5": FIXTURES / "airflow_2_10_5_recorded", "3.3.2": FIXTURES / "airflow_3_3_2_recorded"}
DAG = "triage_live_test"
VERSIONS = pytest.mark.parametrize("version", sorted(RECORDED))


def manifest(version: str) -> dict:
    return json.loads((RECORDED[version] / "manifest.json").read_text(encoding="utf-8"))


def body(version: str, name: str):
    text = (RECORDED[version] / name).read_text(encoding="utf-8")
    return json.loads(text) if name.endswith(".json") else text


@VERSIONS
def test_manifest_says_recorded_from_a_live_airflow(version):
    m = manifest(version)
    assert m["provenance"].startswith(f"RECORDED FROM A LIVE AIRFLOW {version}")
    assert m["airflow_version"] == version and m["api_version"] == ("v2" if version.startswith("3.") else "v1")
    assert set(m["files"]) == {p.name for p in RECORDED[version].iterdir() if p.name != "manifest.json"}
    assert body(version, "version.json")["version"] == version


@VERSIONS
@pytest.mark.parametrize("name, model", [
    ("health.json", HealthInfo), ("version.json", VersionInfo), ("dags.json", AirflowDagCollection),
    ("dag_details.json", AirflowDagDetail), ("tasks.json", AirflowTaskCollection), ("dag_runs.json", AirflowDagRunCollection),
    ("dag_run.json", AirflowDagRun), ("task_instances.json", AirflowTaskInstanceCollection),
    ("pool_task_instances.json", AirflowTaskInstanceCollection),
])
def test_recorded_responses_match_the_schema_models(version, name, model):
    assert model.model_validate(body(version, name)).model_dump()


@VERSIONS
def test_recorded_task_states_are_known_values(version):
    for name in ("task_instances.json", "pool_task_instances.json"):
        for ti in body(version, name)["task_instances"]:
            assert ti["state"] is None or ti["state"] in TASK_STATES


@pytest.fixture
def replay():
    """A read client whose only server is the recorded traffic: exact path + query, else 404."""
    def make(version: str):
        m = manifest(version)
        routes = {(f["path"], f.get("query", "")): name for name, f in m["files"].items() if not name.startswith("clear")}
        seen: list[tuple[str, str]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            key = (request.url.raw_path.decode().split("?")[0], request.url.query.decode())
            seen.append(key)
            name = routes.get(key)
            if name is None:
                return httpx.Response(404, json={"detail": f"not in the recording: {key}"})
            content = (RECORDED[version] / name).read_text(encoding="utf-8")
            if name.endswith(".txt") and m["api_version"] == "v1":
                return httpx.Response(200, text=content)
            return httpx.Response(200, json=json.loads(content))

        http = httpx.Client(base_url="http://airflow", transport=httpx.MockTransport(handler))
        client = AirflowReadClient(AirflowReadConfig(base_url="http://airflow", api_version=m["api_version"]), http=http)
        return client, m, routes, seen
    return make


@VERSIONS
def test_read_client_replays_exactly_the_recorded_requests(version, replay):
    client, m, routes, seen = replay(version)
    run = m["dag_run_id"]
    pool_query = parse_qs(m["files"]["pool_task_instances.json"]["query"])
    assert client.version().version == version
    assert client.health().metadatabase.status == "healthy"
    assert any(d.dag_id == DAG for d in client.list_dags(limit=100).dags)
    assert client.get_dag_details(DAG).dag_id == DAG
    assert [t.task_id for t in client.get_tasks(DAG)] == ["extract", "load", "publish"]
    assert any(r.dag_run_id == run for r in client.list_dag_runs(DAG, limit=10, state=["failed"]))
    assert client.get_dag_run(DAG, run).state == "failed"
    failed = client.list_task_instances(DAG, run, state=["failed"])
    assert [(t.task_id, t.state, t.try_number) for t in failed] == [("load", "failed", 1)]
    pool = client.list_pool_task_instances("default_pool", state=["success"], limit=int(pool_query["limit"][0]),
                                           start_date_gte=datetime.fromisoformat(pool_query["start_date_gte"][0]))
    assert any(t.dag_id == "triage_live_probe" and t.state == "success" for t in pool)
    log = client.get_task_log(DAG, run, "load", 1)
    assert "Connection reset by peer" in log.text
    assert parse_marker_values(log.text) == {"target_write": ["none_confirmed"], "failure_stage": ["pre_write"]}
    assert sorted(seen) == sorted(routes)  # every recorded GET replayed, nothing else requested


@VERSIONS
@pytest.mark.parametrize("name, dry_run", [("clear_dry_run.json", True), ("clear.json", False)])
def test_action_client_sends_the_recorded_clear_body_and_parses_the_real_response(version, name, dry_run):
    m = manifest(version)
    recorded = body(version, name)
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(recorded["status"], json=recorded["response"])

    http = httpx.Client(base_url="http://airflow", transport=httpx.MockTransport(handler))
    client = AirflowActionClient(AirflowActionConfig(base_url="http://airflow", api_version=m["api_version"],
                                                     token="t"), http=http)
    refs = client.clear_task_instances(DAG, ClearTaskInstancesBody(dry_run=dry_run, dag_run_id=m["dag_run_id"],
                                                                   task_ids=["load", "publish"]))
    assert json.loads(sent[0].content) == recorded["request"]  # byte-for-byte the body real Airflow accepted
    assert sent[0].url.path == m["files"][name]["path"]
    assert recorded["status"] == 200 and sorted(r.task_id for r in refs) == ["load", "publish"]
    assert {r.dag_run_id for r in refs} == {m["dag_run_id"]}
