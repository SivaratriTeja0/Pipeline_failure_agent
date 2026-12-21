"""Connect a platform: replace a connection's read credentials (SPEC B4, PUT /airflow-connections/{id}/read-credentials).

From Stage 1 on the owner's own Airflow 3.3.2 (2026-11-09): the API allowed it but the page had no form, so a token
that expired (Airflow 3 tokens last 24 hours) or could no longer be decrypted meant deleting the connection, which
unregisters its pipelines. The form keeps the connection, its pipelines and its incidents.

DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK. Presentation only: the API checks the credentials, refuses a 401,
and enforces ENGINEER or ADMIN.
"""

import json

import httpx
import pytest

from tests.integration.test_servers_start import app_for
from tests.integration.test_set_up_healing_ui import start_server

ENGINEER = {"X-Demo-Principal": "demo-engineer"}
BODY = {"name": "Kept", "base_url": "http://fake-airflow", "environment": "development",
        "username": "env:UI_TEST_AIRFLOW_USERNAME", "password": "env:UI_TEST_AIRFLOW_PASSWORD"}


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    url, proc, log = start_server(tmp_path_factory.mktemp("replace-read"))
    try:
        r = httpx.post(f"{url}/airflow-connections", headers=ENGINEER, json=BODY, timeout=30)
        assert r.status_code == 201, r.text
        yield url, r.json()["connection_id"]
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


@pytest.fixture
def puts(monkeypatch):
    sent: list[tuple[str, dict]] = []
    original = httpx.Client.send

    def record(self, request, *args, **kwargs):
        if request.method == "PUT" and request.url.path.endswith("/read-credentials"):
            sent.append((request.url.path, json.loads(request.content)))
        return original(self, request, *args, **kwargs)

    monkeypatch.setattr(httpx.Client, "send", record)
    return sent


def test_an_engineer_replaces_read_credentials_and_keeps_the_connection(server, puts):
    url, conn_id = server
    before = httpx.get(f"{url}/airflow-connections", headers=ENGINEER).json()
    version = next(c for c in before if c["connection_id"] == conn_id)["credential_version"]
    at = app_for(url, "Connect a platform")  # an ENGINEER, not an admin
    assert at.selectbox(key="read-conn").value == conn_id
    fields = {ti.label: ti for ti in at.text_input if (ti.key or "").startswith("replace-read-")}
    fields["New username"].set_value("env:UI_TEST_AIRFLOW_USERNAME")
    fields["New password"].set_value("env:UI_TEST_AIRFLOW_PASSWORD")
    next(b for b in at.button if b.label == "Replace read credentials").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    assert puts == [(f"/airflow-connections/{conn_id}/read-credentials",
                     {"username": "env:UI_TEST_AIRFLOW_USERNAME", "password": "env:UI_TEST_AIRFLOW_PASSWORD",
                      "token": None})]
    assert any("Replaced the read credentials of Kept" in s.value for s in at.success)
    after = httpx.get(f"{url}/airflow-connections", headers=ENGINEER).json()
    assert [c["connection_id"] for c in after] == [conn_id]  # the same connection, not a new one
    assert next(c for c in after if c["connection_id"] == conn_id)["credential_version"] > version


def test_choosing_token_shows_only_the_token_field(server, puts):
    url, conn_id = server
    at = app_for(url, "Connect a platform")
    access = at.radio(key="replace-read-mode")
    assert access.form_id == ""  # outside the form, so the fields change at once
    access.set_value("Token").run()
    labels = [ti.label for ti in at.text_input if (ti.key or "").startswith("replace-read-")]
    assert labels == ["New token"]
    next(ti for ti in at.text_input if ti.key == "replace-read-token").set_value("a-fresh-token")
    next(b for b in at.button if b.label == "Replace read credentials").click()
    at.run()
    assert puts[-1][1] == {"username": None, "password": None, "token": "a-fresh-token"}
