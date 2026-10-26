"""Connect Airflow in the UI: the Airflow version is detected by the API and asked for only when detection failed.

DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK. The FAKE AIRFLOW serves REST API v1 only, so it is detected as
Airflow 2. After a ``version_unknown`` refusal (simulated here through the page's own session flag, since the FAKE
AIRFLOW is always detected) the form offers Airflow 2 or Airflow 3 and sends the chosen API version.
"""

import json

import httpx
import pytest

from tests.integration.test_servers_start import app_for
from tests.integration.test_set_up_healing_ui import start_server


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    url, proc, log = start_server(tmp_path_factory.mktemp("connect-version"))
    try:
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


@pytest.fixture
def bodies(monkeypatch):
    """The JSON body of every POST /airflow-connections the UI sends."""
    sent: list[dict] = []
    original = httpx.Client.send

    def record(self, request, *args, **kwargs):
        if request.method == "POST" and request.url.path == "/airflow-connections":
            sent.append(json.loads(request.content))
        return original(self, request, *args, **kwargs)

    monkeypatch.setattr(httpx.Client, "send", record)
    return sent


def fill(at, name):
    fields = {ti.label: ti for ti in at.text_input}
    fields["Name"].set_value(name)
    fields["Airflow URL"].set_value("http://fake-airflow")
    fields["Username"].set_value("env:UI_TEST_AIRFLOW_USERNAME")
    fields["Password"].set_value("env:UI_TEST_AIRFLOW_PASSWORD")


def test_the_version_is_not_asked_for_and_is_detected(server, bodies):
    at = app_for(server, "Connect Airflow")
    assert not [r for r in at.radio if r.label == "Airflow version"]
    fill(at, "Detected")
    next(b for b in at.button if b.label == "Connect").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    assert bodies and "api_version" not in bodies[-1]  # the API decides
    assert any("Connected Detected" in s.value for s in at.success)
    conns = httpx.get(f"{server}/airflow-connections", headers={"X-Demo-Principal": "demo-engineer"}).json()
    assert next(c for c in conns if c["name"] == "Detected")["api_version"] == "v1"


def test_after_detection_failed_the_form_asks_and_sends_the_choice(server, bodies):
    at = app_for(server, "Connect Airflow")
    at.session_state["connect_choose_version"] = True
    at.session_state["connect_version_note"] = "could not tell whether this is Airflow 2 or Airflow 3: choose one"
    at.run()
    radio = next(r for r in at.radio if r.label == "Airflow version")
    assert list(radio.options) == ["Airflow 2", "Airflow 3"]
    assert any("Airflow 2 or Airflow 3" in w.value for w in at.warning)
    radio.set_value("Airflow 2")
    fill(at, "Chosen")
    next(b for b in at.button if b.label == "Connect").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    assert bodies[-1]["api_version"] == "v1"
    assert any("Connected Chosen" in s.value for s in at.success)
    assert "connect_choose_version" not in at.session_state  # asked once, then forgotten
