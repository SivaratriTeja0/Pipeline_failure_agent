"""The three "set up healing" pointers (Connect a platform, the Solution card, Pipelines) only show the way.

Each one may only open Register Pipeline: clicking it sends no state-changing request (GET only), turns nothing on,
pre-fills no approvers or allowed actions, and hides no blocking reason. Turning healing on still needs a HUMAN
ADMIN saving Register Pipeline. DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK throughout.
"""

import subprocess
import sys

import httpx
import pytest

from tests.integration.test_servers_start import (HERO, REPO, UI_AIRFLOW_ENV, app_for, demo_env, free_port,
                                                  wait_for)

ADMIN, ENGINEER = {"X-Demo-Principal": "demo-admin"}, {"X-Demo-Principal": "demo-engineer"}
# Registered with healing OFF for this pipeline (global HEALING_ENABLED is on), so Accept & fix is blocked by a
# pipeline setting an admin can change on Register Pipeline.
REG = {"pipeline_id": "sales_etl", "platform": "airflow", "environment": "production", "healing_enabled": False,
       "allowed_actions": ["RETRY_FAILED_TASK"], "approver_ids": ["demo-engineer"],
       "task_policies": {t: {"task_type": "upsert", "write_mode": "merge", "idempotent": True,
                             "state_mechanism": "none", "concurrency_behavior": "forbid_overlap"}
                         for t in ("extract", "load", "publish")}}
PIPELINE_OFF = "healing is off for pipeline sales_etl"  # actions/approval/service.py approval_blockers


def start_server(tmp):
    port = free_port()
    log = open(tmp / "api.log", "wb")
    env = {**demo_env(tmp, **UI_AIRFLOW_ENV), "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": ""}
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "api.main:app", "--port", str(port)], cwd=REPO,
                            env=env, stdout=log, stderr=subprocess.STDOUT)
    url = f"http://127.0.0.1:{port}"
    wait_for(f"{url}/health")
    return url, proc, log


def diagnosed_with_healing_off(url: str) -> str:
    assert httpx.post(f"{url}/pipelines/register", json=REG, headers=ADMIN).status_code == 201
    triage = httpx.post(f"{url}/triage", json={"pipeline_id": "sales_etl", "failure": HERO}, headers=ENGINEER,
                        timeout=60)
    assert triage.status_code == 201, triage.text
    return triage.json()["incident_id"]


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    url, proc, log = start_server(tmp_path_factory.mktemp("set-up-healing"))
    try:
        diagnosed_with_healing_off(url)
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


@pytest.fixture
def requests_sent(monkeypatch):
    """Every HTTP request the UI sends (method, path), recorded at the transport, while the test clicks."""
    sent: list[tuple[str, str]] = []
    original = httpx.Client.send

    def record(self, request, *args, **kwargs):
        sent.append((request.method, request.url.path))
        return original(self, request, *args, **kwargs)

    monkeypatch.setattr(httpx.Client, "send", record)
    return sent


def registration(url: str, pipeline_id: str) -> dict:
    return httpx.get(f"{url}/pipelines/{pipeline_id}", headers=ADMIN).json()


def assert_opened_register_pipeline_unchanged(at, url: str, pipeline_id: str, before: dict,
                                              sent: list[tuple[str, str]]) -> None:
    assert not at.exception, [e.value for e in at.exception]
    assert sent, "the click was not recorded"
    assert {method for method, _ in sent} == {"GET"}, sent  # no state-changing request at all
    assert at.sidebar.radio[0].value == "Register Pipeline"
    assert next(s for s in at.selectbox if s.label == "Start from").value == pipeline_id
    toggle = next(t for t in at.toggle if t.label.startswith("Healing on for this pipeline"))
    assert toggle.value is False  # shown as saved: off; nothing is turned on
    actions = next(m for m in at.multiselect if m.label == "Allowed actions")
    assert list(actions.value) == list(before["allowed_actions"])  # the saved values only, nothing pre-filled
    approvers = next(m for m in at.multiselect if m.label == "Approvers")
    assert list(approvers.value) == list(before["approver_ids"])  # the saved list only, nothing pre-filled
    assert registration(url, pipeline_id) == before  # the server's registration is unchanged


# ---------------------------------------------------------------- A: Connect a platform, after registering a DAG


def test_A_after_registering_the_message_says_an_admin_turns_healing_on_and_the_button_only_opens_settings(
        server, requests_sent):
    at = app_for(server, "Connect a platform", principal="demo-admin")  # the button is an admin's (an engineer asks)
    fields = {ti.label: ti for ti in at.text_input}
    fields["Name"].set_value("Set-up-healing test")
    fields["Airflow URL"].set_value("http://fake-airflow")
    fields["Username"].set_value("env:UI_TEST_AIRFLOW_USERNAME")
    fields["Password"].set_value("env:UI_TEST_AIRFLOW_PASSWORD")
    next(b for b in at.button if b.label == "Connect").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    unregistered = next(e.label.split(" · ")[0] for e in at.expander if e.label.endswith("· not registered"))
    form_buttons = [b for b in at.button if b.label == "Register this pipeline"]
    index = [e.label.split(" · ")[0] for e in at.expander if " task(s) · " in e.label].index(unregistered)
    form_buttons[index].click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]

    message = " ".join(s.value for s in at.success)
    assert f"Registered {unregistered} (healing off). Its failures now show on Failed Runs." in message
    assert "a HUMAN ADMIN must turn healing on in Register Pipeline" in message
    assert "approvers and allowed actions must also be set there" in message
    before = registration(server, unregistered)
    assert before["healing_enabled"] is False

    requests_sent.clear()
    next(b for b in at.button if b.label == "Set up healing").click()
    at.run()
    assert_opened_register_pipeline_unchanged(at, server, unregistered, before, requests_sent)


# ---------------------------------------------------------------- B: the Solution card, Accept & fix blocked


def test_B_admin_sees_every_blocking_reason_and_a_button_that_only_opens_settings(server, requests_sent):
    at = app_for(server, "Incident Details", principal="demo-admin")
    # SPEC L5: an ADMIN never approves, so the card offers Request approval (which changes nothing) instead
    assert not [b for b in at.button if b.label == "Accept & fix"]
    assert [b for b in at.button if b.label == "Request approval"]
    warning = next(w.value for w in at.warning if w.value.startswith("Accept & fix is unavailable"))
    assert PIPELINE_OFF in warning  # the full reason, unchanged
    hint = " ".join(c.value for c in at.caption)
    assert "You can change the pipeline's healing settings in Register Pipeline" in hint
    # I22: turning healing on later never unblocks this diagnosis; the card says what to do instead
    assert "after saving, come back to this incident and use Diagnose again" in hint
    before = registration(server, "sales_etl")

    requests_sent.clear()
    next(b for b in at.button if b.label == "Set up healing").click()
    at.run()
    assert_opened_register_pipeline_unchanged(at, server, "sales_etl", before, requests_sent)


def test_B_non_admin_sees_every_blocking_reason_and_ask_an_admin_with_no_button(server, requests_sent):
    at = app_for(server, "Incident Details", principal="demo-engineer")
    assert next(b for b in at.button if b.label == "Accept & fix").disabled is True
    warning = next(w.value for w in at.warning if w.value.startswith("Accept & fix is unavailable"))
    assert PIPELINE_OFF in warning
    hint = " ".join(c.value for c in at.caption)
    assert "Ask an admin to change the pipeline's healing settings in Register Pipeline" in hint
    assert "after saving, come back to this incident and use Diagnose again" in hint
    assert not [b for b in at.button if b.label in ("Set up healing", "Open healing settings")]
    assert {method for method, _ in requests_sent} <= {"GET"}, requests_sent


def test_B_non_admin_engineer_can_ask_an_admin_which_sends_one_request_and_changes_nothing(server, requests_sent):
    """SPEC Part Q: the healing setup request, from the card. One POST, nothing else; the server's registration is
    unchanged and the message lists what the server says is missing."""
    at = app_for(server, "Incident Details", principal="demo-engineer")
    before = registration(server, "sales_etl")
    next(t for t in at.text_input if t.label == "Note for the admins (optional)").set_value("nightly blips")
    requests_sent.clear()
    next(b for b in at.button if b.label == "Ask an admin to set up healing").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    posts = [(m, p) for m, p in requests_sent if m != "GET"]
    assert posts == [("POST", "/pipelines/sales_etl/healing-setup-request")], requests_sent
    message = " ".join(s.value for s in at.success)
    assert "Sent to the admins. Nothing was changed." in message and "healing switch is off" in message
    assert registration(server, "sales_etl") == before


@pytest.mark.parametrize("principal", ["demo-admin", "demo-viewer"])
def test_B_the_ask_an_admin_button_is_only_for_non_admin_engineers(server, principal):
    at = app_for(server, "Incident Details", principal=principal)
    assert not [b for b in at.button if b.label == "Ask an admin to set up healing"]


def test_B_after_the_admin_saves_healing_on_the_card_offers_diagnose_again(tmp_path, requests_sent):
    """The whole path the sentence describes, through the UI: Set up healing, save on Register Pipeline, come back
    to the incident, and Diagnose again is there. Its own server, so the shared one keeps healing off."""
    url, proc, log = start_server(tmp_path)
    try:
        incident_id = diagnosed_with_healing_off(url)
        at = app_for(url, "Overview", principal="demo-admin")
        at.session_state["incident_id"] = incident_id
        at.sidebar.radio[0].set_value("Incident Details")
        at.run()
        next(b for b in at.button if b.label == "Set up healing").click()
        at.run()
        next(t for t in at.toggle if t.label.startswith("Healing on for this pipeline")).set_value(True)
        next(b for b in at.button if b.label == "Register pipeline").click()
        at.run()
        assert not at.exception, [e.value for e in at.exception]
        assert registration(url, "sales_etl")["healing_enabled"] is True  # saved by the admin, on the server

        at.sidebar.radio[0].set_value("Incident Details")  # back to the same incident
        at.run()
        assert not at.exception, [e.value for e in at.exception]
        assert at.session_state["incident_id"] == incident_id
        assert any(w.value.startswith("This plan cannot run:") and "diagnose again" in w.value for w in at.warning)
        assert [b for b in at.button if b.label == "Diagnose again"]
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


# ---------------------------------------------------------------- C: Pipelines page


def test_C_admin_sees_open_healing_settings_which_only_opens_register_pipeline(server, requests_sent):
    at = app_for(server, "Pipelines", principal="demo-admin")
    button = next(b for b in at.button if b.label == "Open healing settings" and b.key == "heal-settings-sales_etl")
    assert "requires a HUMAN ADMIN" in (button.help or "") and "nothing changes until you save" in (button.help or "")
    before = registration(server, "sales_etl")

    requests_sent.clear()
    button.click()
    at.run()
    assert_opened_register_pipeline_unchanged(at, server, "sales_etl", before, requests_sent)


@pytest.mark.parametrize("principal", ["demo-engineer", "demo-approver-2", "demo-viewer"])
def test_C_only_an_admin_sees_open_healing_settings(server, principal, requests_sent):
    at = app_for(server, "Pipelines", principal=principal)
    assert not [b for b in at.button if b.label == "Open healing settings"]
    assert {method for method, _ in requests_sent} <= {"GET"}, requests_sent
