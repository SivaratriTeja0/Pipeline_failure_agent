"""Phase 2.4: the Solution card links into the person's own Airflow (task log, DAG run, DAG code, and the admin
page for a connection or Variable problem), through the HTTP API.

Links are built by code from the incident's identifiers and the connection's web address. That is the API address
unless the connection records a separate web address (e.g. behind a proxy). The server never fetches a link, and
FAKE AIRFLOW (DEMO) has no web UI, so a demo incident gets no links and says why.
"""

from tests.integration.test_guided_fix import (PUBLIC_HOST, RUN, card_of, concluded, diagnose, guided_api,
                                               set_error)

RUN_Q = "scheduled__2026-10-08T00%3A00%3A00%2B00%3A00"


def by_key(solution: dict) -> dict[str, str]:
    return {link["key"]: link["url"] for link in solution["airflow_links"]}


def test_a_connected_airflow_gets_links_to_the_failed_task_log_and_run():
    api, _ = guided_api()
    solution = card_of(api, diagnose(api))
    links = by_key(solution)
    assert links["task_log"] == f"{PUBLIC_HOST}/dags/sales_etl/grid?dag_run_id={RUN_Q}&task_id=load&tab=logs"
    assert links["dag_run"] == f"{PUBLIC_HOST}/dags/sales_etl/grid?dag_run_id={RUN_Q}"
    assert solution["airflow_links_note"] is None
    assert not [r for r in api.state.request_log if "/grid" in r.path or r.path.endswith("/code")]


def test_a_separate_web_address_set_by_an_admin_is_used_and_audited():
    api, cid = guided_api()
    refused = api.client.put(f"/airflow-connections/{cid}/web-url", headers=api.h("human-engineer"),
                             json={"web_url": "http://localhost:8080"})
    assert refused.status_code == 403
    bad = api.client.put(f"/airflow-connections/{cid}/web-url", headers=api.h("human-admin"),
                         json={"web_url": "javascript:alert(1)"})
    assert bad.status_code == 422 and "scheme" in bad.text
    ok = api.client.put(f"/airflow-connections/{cid}/web-url", headers=api.h("human-admin"),
                        json={"web_url": "http://localhost:8080/"})
    assert ok.status_code == 200 and ok.json()["web_url"] == "http://localhost:8080", ok.text
    assert by_key(card_of(api, diagnose(api)))["task_log"].startswith("http://localhost:8080/dags/sales_etl/grid?")
    events = api.container.audit_store.for_incident(f"connection:{cid}")
    assert any(e.payload.get("web_url") == "http://localhost:8080" and e.payload.get("by") == "human-admin"
               for e in events)
    cleared = api.client.put(f"/airflow-connections/{cid}/web-url", headers=api.h("human-admin"), json={"web_url": None})
    assert cleared.status_code == 200 and cleared.json()["web_url"] is None


def test_a_web_address_can_be_given_when_connecting():
    api, _ = guided_api()
    created = api.post("/airflow-connections", who="human-engineer", json={
        "name": "Proxied Airflow", "base_url": PUBLIC_HOST, "web_url": "https://airflow-ui.ravi.example",
        "environment": "production", "username": "ravi-reader", "password": "reader-password-123"})  # check-no-secrets: allow (deliberate fake test data)
    assert created.status_code == 201 and created.json()["web_url"] == "https://airflow-ui.ravi.example", created.text
    listed = {v["connection_id"]: v for v in api.get("/airflow-connections").json()}
    assert listed[created.json()["connection_id"]]["web_url"] == "https://airflow-ui.ravi.example"
    bad = api.post("/airflow-connections", who="human-engineer", json={
        "name": "Bad", "base_url": PUBLIC_HOST, "web_url": "https://u:p@airflow.example", "environment": "production",
        "username": "ravi-reader", "password": "reader-password-123"})  # check-no-secrets: allow (deliberate fake test data)
    assert bad.status_code == 422 and "credentials" in bad.text


def test_an_undefined_connection_links_to_the_connections_page_and_the_dag_code():
    api, _ = guided_api(provider=concluded("CONFIGURATION", "missing_object"))
    set_error(api, "airflow.exceptions.AirflowNotFoundException: The conn_id `warehouse_prod` isn't defined")
    solution = card_of(api, diagnose(api))
    assert solution["card"]["fix_type"] == "GUIDED_MANUAL"
    links = by_key(solution)
    assert links["connections"] == f"{PUBLIC_HOST}/connection/list/"
    assert links["dag_code"] == f"{PUBLIC_HOST}/dags/sales_etl/code"


def test_fake_airflow_has_no_web_ui_so_a_demo_incident_gets_no_links_and_says_why():
    api, _ = guided_api(live=False)
    solution = card_of(api, diagnose(api))
    assert solution["airflow_links"] == []
    assert "FAKE AIRFLOW" in solution["airflow_links_note"]


def test_the_default_demo_platform_gets_no_links_either():
    from tests.api_helpers import build_api

    api = build_api()
    api.register()
    incident_id = api.triage().json()["incident_id"]
    solution = api.get(f"/incidents/{incident_id}/solution").json()
    assert solution["airflow_links"] == [] and "FAKE AIRFLOW" in solution["airflow_links_note"]
