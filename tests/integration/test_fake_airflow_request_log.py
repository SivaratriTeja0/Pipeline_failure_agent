"""FAKE AIRFLOW (DEMO) serves its request log over HTTP (used to check, from outside the process, which mutating
requests reached it). Found in Step 3: the route returned 500 once any request had a JSON body."""

from fastapi.testclient import TestClient

from demo.fake_airflow.app import create_app
from demo.fake_airflow.state import load_scenario
from tests.airflow_helpers import HERO_DAG, HERO_RUN


def test_request_log_is_served_after_a_request_with_a_json_body():
    client = TestClient(create_app(load_scenario("hero_transient_network")), base_url="http://fake-airflow")
    preview = client.post(f"/api/v1/dags/{HERO_DAG}/clearTaskInstances",
                          json={"dry_run": True, "dag_run_id": HERO_RUN, "task_ids": ["load"], "only_failed": True})
    assert preview.status_code == 200
    log = client.get("/_fake/requests")
    assert log.status_code == 200
    clear = [r for r in log.json() if r["method"] == "POST"]
    assert clear and clear[0]["body"]["dry_run"] is True and clear[0]["path"].endswith("/clearTaskInstances")
