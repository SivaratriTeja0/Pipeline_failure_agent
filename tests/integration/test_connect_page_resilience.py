"""Connect a platform, from Stage 1 on the owner's own Airflow 3.3.2 (2026-11-09).

1. A connection whose DAG list fails (its stored token could no longer be decrypted, so the API answered 503) stopped
   the whole page at the Import card: an admin no longer saw write access, AI use, the web address or Delete, the card
   needed to remove that very connection. The failure now ends only the Import card.
2. Two connections with the same name and Airflow URL looked identical in every picker; each now shows its id.

DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK. Presentation only: the API decides everything.
"""

import httpx
import pytest

from tests.integration.test_servers_start import app_for
from tests.integration.test_set_up_healing_ui import start_server

ENGINEER = {"X-Demo-Principal": "demo-engineer"}
BODY = {"name": "Same name", "base_url": "http://fake-airflow", "environment": "development",
        "username": "env:UI_TEST_AIRFLOW_USERNAME", "password": "env:UI_TEST_AIRFLOW_PASSWORD"}


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    url, proc, log = start_server(tmp_path_factory.mktemp("connect-resilience"))
    try:
        ids = []
        for _ in range(2):
            r = httpx.post(f"{url}/airflow-connections", headers=ENGINEER, json=BODY, timeout=30)
            assert r.status_code == 201, r.text
            ids.append(r.json()["connection_id"])
        yield url, ids
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


@pytest.fixture
def first_dag_list_fails(server, monkeypatch):
    """The first connection's DAG list answers 503, as when its stored token cannot be decrypted."""
    _, ids = server
    original = httpx.Client.send

    def send(self, request, *args, **kwargs):
        if request.method == "GET" and request.url.path == f"/airflow-connections/{ids[0]}/dags":
            return httpx.Response(503, json={"detail": "token: cannot decrypt (wrong SECRETS_ENCRYPTION_KEY?)"},
                                  request=request)
        return original(self, request, *args, **kwargs)

    monkeypatch.setattr(httpx.Client, "send", send)


def _text(at) -> str:
    return " ".join(m.value for m in at.markdown)


def test_a_failing_dag_list_ends_only_the_import_card(server, first_dag_list_fails):
    url, ids = server
    at = app_for(url, "Connect a platform", principal="demo-admin")
    assert at.selectbox(key="import-conn").value == ids[0]  # the failing one is picked by default
    assert any("503" in e.value for e in at.error)
    page = _text(at)
    for section in ("Write access for healing", "AI use for this connection", "Delete a connection"):
        assert section in page, section
    assert at.selectbox(key="delete-conn-pick").options  # the admin can still pick and delete it


def test_every_connection_picker_shows_the_connection_id(server):
    url, ids = server
    at = app_for(url, "Connect a platform", principal="demo-admin")
    for key in ("import-conn", "write-conn", "ai-conn", "delete-conn-pick"):
        options = at.selectbox(key=key).options
        assert len(set(options)) == len(options) == 2, (key, options)  # never two identical labels
        assert all(any(i in o for o in options) for i in ids), (key, options)
