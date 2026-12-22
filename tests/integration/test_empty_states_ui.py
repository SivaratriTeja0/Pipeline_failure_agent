"""Empty pages point the way in: Connect a platform while nothing is connected, then Failed Runs. Run Triage (a raw failure
payload) is the advanced route, last in the sidebar as "Advanced: paste a failure"; its page key is unchanged, so
links keep working. Every pointer is navigation only: GET requests, nothing changed.

DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK, on a fresh server with no connection, pipeline or incident.
"""

import httpx
import pytest

from tests.integration.test_servers_start import app_for
from tests.integration.test_set_up_healing_ui import start_server

ENGINEER = {"X-Demo-Principal": "demo-engineer"}


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    url, proc, log = start_server(tmp_path_factory.mktemp("empty-states"))
    try:
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


@pytest.fixture
def requests_sent(monkeypatch):
    sent: list[tuple[str, str]] = []
    original = httpx.Client.send

    def record(self, request, *args, **kwargs):
        sent.append((request.method, request.url.path))
        return original(self, request, *args, **kwargs)

    monkeypatch.setattr(httpx.Client, "send", record)
    return sent


def empties(at) -> str:
    return " ".join(m.value for m in at.markdown if "tr-empty" in m.value)


def test_run_triage_is_last_in_the_sidebar_as_the_advanced_route(server):
    at = app_for(server, "Overview")
    options = at.sidebar.radio[0].options
    assert options[-1].endswith("Advanced: paste a failure")
    assert not any(o.endswith(": Run Triage") for o in options)
    triage = app_for(server, "Run Triage")  # the page key still works
    assert not triage.exception
    assert any("Advanced: paste a failure" in m.value for m in triage.markdown)


@pytest.mark.parametrize("page, key", [("Overview", "overview"), ("Pipelines", "pipelines"),
                                       ("Run Triage", "triage"), ("Incident Details", "incidents"),
                                       ("Reports", "reports")])
def test_with_nothing_connected_empty_pages_point_to_connect_airflow(server, requests_sent, page, key):
    at = app_for(server, page)
    assert not at.exception, [e.value for e in at.exception]
    assert "Connect" in empties(at) and "Failed Runs" in empties(at)
    button = next(b for b in at.button if b.key == f"next-connect-{key}")
    assert button.label == "Connect a platform"
    requests_sent.clear()
    button.click()
    at.run()
    assert at.sidebar.radio[0].value == "Connect a platform"
    assert {m for m, _ in requests_sent} == {"GET"}, requests_sent  # navigation only
    assert "webhooks/failure" not in empties(at)


def test_once_connected_empty_pages_point_to_failed_runs(tmp_path, requests_sent):
    url, proc, log = start_server(tmp_path)
    try:
        created = httpx.post(f"{url}/airflow-connections", headers=ENGINEER, timeout=30, json={
            "name": "Demo", "base_url": "http://fake-airflow", "environment": "development",
            "username": "env:UI_TEST_AIRFLOW_USERNAME", "password": "env:UI_TEST_AIRFLOW_PASSWORD"})
        assert created.status_code == 201, created.text
        at = app_for(url, "Overview")
        assert not [b for b in at.button if b.key == "next-connect-overview"]
        button = next(b for b in at.button if b.key == "next-failed-overview")
        assert button.label == "Failed Runs"
        requests_sent.clear()
        button.click()
        at.run()
        assert at.sidebar.radio[0].value == "Failed Runs"
        assert {m for m, _ in requests_sent} == {"GET"}, requests_sent
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()
