"""Connect a platform: remove a connection's write access (SPEC B4, DELETE /airflow-connections/{id}/write-credentials).

From Stage 2 on the owner's own Airflow 3.3.2 (2026-11-12): a write token saved on the wrong connection could not be
removed from the page, although the API allows it. The card now offers "Remove write access" to a HUMAN ADMIN, only
when write access is saved, and only after a confirmation box is ticked (the viewer shows no confirm dialogs).

DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK. Presentation only: the API enforces HUMAN ADMIN, gives a new
credential version, BLOCKS unexecuted plans and audits AIRFLOW_CREDENTIALS_REMOVED (tested in tests/security).
"""

import subprocess
import sys

import httpx
import pytest

from tests.integration.test_servers_start import REPO, UI_AIRFLOW_ENV, app_for, demo_env, free_port, wait_for

ENGINEER, ADMIN = {"X-Demo-Principal": "demo-engineer"}, {"X-Demo-Principal": "demo-admin"}
READ = {"environment": "development", "base_url": "http://fake-airflow",
        "username": "env:UI_TEST_AIRFLOW_USERNAME", "password": "env:UI_TEST_AIRFLOW_PASSWORD"}
# The demo server has no SECRETS_ENCRYPTION_KEY, so write access is an env: reference listed for write (SPEC B4).
WRITE_ENV = {"UI_TEST_WRITER_TOKEN": "ui-test-write-token-not-a-secret",
             "CREDENTIAL_ENV_WRITE_NAMES": "UI_TEST_WRITER_TOKEN"}
WRITE = {"username": None, "password": None, "token": "env:UI_TEST_WRITER_TOKEN"}


def start_server(tmp):
    port = free_port()
    log = open(tmp / "api.log", "wb")
    env = {**demo_env(tmp, **UI_AIRFLOW_ENV, **WRITE_ENV), "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": ""}
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "api.main:app", "--port", str(port)], cwd=REPO,
                            env=env, stdout=log, stderr=subprocess.STDOUT)
    url = f"http://127.0.0.1:{port}"
    wait_for(f"{url}/health")
    return url, proc, log


def connection(url: str, name: str, *, write: bool) -> str:
    r = httpx.post(f"{url}/airflow-connections", headers=ENGINEER, json={"name": name, **READ}, timeout=30)
    assert r.status_code == 201, r.text
    cid = r.json()["connection_id"]
    if write:
        w = httpx.put(f"{url}/airflow-connections/{cid}/write-credentials", headers=ADMIN, json=WRITE, timeout=30)
        assert w.status_code == 200, w.text
    return cid


def view(url: str, cid: str) -> dict:
    return next(c for c in httpx.get(f"{url}/airflow-connections", headers=ADMIN).json() if c["connection_id"] == cid)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    url, proc, log = start_server(tmp_path_factory.mktemp("remove-write"))
    try:
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


@pytest.fixture
def deletes(monkeypatch):
    sent: list[str] = []
    original = httpx.Client.send

    def record(self, request, *args, **kwargs):
        if request.method == "DELETE":
            sent.append(request.url.path)
        return original(self, request, *args, **kwargs)

    monkeypatch.setattr(httpx.Client, "send", record)
    return sent


def _remove_button(at):
    return [b for b in at.button if b.label == "Remove write access"]


def test_an_admin_removes_write_access_only_after_ticking_the_box(server, deletes):
    cid = connection(server, "Wrong one", write=True)
    version = view(server, cid)["credential_version"]
    at = app_for(server, "Connect a platform", principal="demo-admin")
    at.selectbox(key="write-conn").set_value(cid).run()

    _remove_button(at)[0].click().run()  # not confirmed: nothing is sent
    assert not at.exception, [e.value for e in at.exception]
    assert deletes == []
    assert any("Tick the box" in w.value for w in at.warning)
    assert view(server, cid)["write_configured"] is True

    at.checkbox(key=f"remove-write-confirm-{cid}").check().run()
    _remove_button(at)[0].click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert deletes == [f"/airflow-connections/{cid}/write-credentials"]
    assert any("Removed the write access of Wrong one" in s.value for s in at.success)
    after = view(server, cid)
    assert after["write_configured"] is False and after["write_access"] == "none"
    assert after["credential_version"] > version  # a new credential version: open plans were blocked by the API
    at.selectbox(key="write-conn").set_value(cid).run()
    assert _remove_button(at) == []  # nothing left to remove


def test_no_remove_button_without_saved_write_access(server):
    cid = connection(server, "Read only", write=False)
    at = app_for(server, "Connect a platform", principal="demo-admin")
    at.selectbox(key="write-conn").set_value(cid).run()
    assert _remove_button(at) == []


def test_an_engineer_never_sees_the_remove_button(server):
    connection(server, "Has write", write=True)
    at = app_for(server, "Connect a platform")  # demo-engineer
    assert _remove_button(at) == []
