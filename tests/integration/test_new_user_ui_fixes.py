"""Fixes from the new-user walkthrough (2026-10-30), first use and Connect a platform: what a new admin and a new
engineer see. Presentation only; the API enforces every role regardless."""

import subprocess
import sys

import httpx
import pytest

from tests.integration.test_servers_start import (REPO, api_server, app_for, demo_env, free_port,  # noqa: F401
                                                  login_app, sign_in, wait_for)

ADMIN_PASSWORD = "walkthrough admin password"


@pytest.fixture(scope="module")
def fresh_deployment(tmp_path_factory):
    """Token sign-in on a new database whose only principal is the first admin (bootstrap-admin)."""
    tmp = tmp_path_factory.mktemp("fresh")
    env = {**demo_env(tmp, AUTH_PROVIDER="token"), "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": ""}  # A-05
    subprocess.run([sys.executable, "-m", "api.cli", "bootstrap-admin", "--id", "acme-admin", "--password-stdin"],
                   cwd=REPO, env=env, check=True, capture_output=True, input=ADMIN_PASSWORD + "\n", text=True)
    port = free_port()
    log = open(tmp / "api.log", "wb")
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "api.main:app", "--port", str(port)], cwd=REPO,
                            env=env, stdout=log, stderr=subprocess.STDOUT)
    url = f"http://127.0.0.1:{port}"
    try:
        wait_for(f"{url}/health")
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


def text(at) -> str:
    return " ".join([m.value for m in at.markdown] + [c.value for c in at.caption] + [i.value for i in at.info]
                    + [w.value for w in at.warning])


def test_sign_in_page_does_not_say_welcome_back(fresh_deployment):
    assert "Welcome back" not in text(login_app(fresh_deployment))


def test_a_new_admin_is_pointed_to_adding_the_team_first(fresh_deployment):
    at = sign_in(login_app(fresh_deployment), "acme-admin", ADMIN_PASSWORD)
    labels = [b.label for b in at.button]
    assert "Add your team" in labels and labels.index("Add your team") < labels.index("Connect a platform")


def test_the_users_list_shows_a_new_person_straight_after_create(fresh_deployment):
    at = sign_in(login_app(fresh_deployment), "acme-admin", ADMIN_PASSWORD)
    at.sidebar.radio(key="nav").set_value("Users").run()
    assert "People" in text(at) and "Principals" not in " ".join(m.value for m in at.markdown)
    next(t for t in at.text_input if t.label == "Username").set_value("ravi")
    next(m for m in at.multiselect if m.label == "Roles").set_value(["ENGINEER"])
    next(b for b in at.button if b.label == "Create").click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert any("One-time password for ravi" in s.value for s in at.success)
    table = at.dataframe[0].value
    assert "ravi" in set(table["person"]) and "2 in total" in text(at)


def test_engineers_do_not_see_admin_only_connection_cards(api_server):
    url, _ = api_server
    created = httpx.post(f"{url}/airflow-connections", headers={"X-Demo-Principal": "demo-engineer"}, timeout=60,
                         json={"name": "Cards", "base_url": "http://fake-airflow", "environment": "development",
                               "username": "env:UI_TEST_AIRFLOW_USERNAME",
                               "password": "env:UI_TEST_AIRFLOW_PASSWORD"})
    assert created.status_code == 201, created.text
    engineer = app_for(url, "Connect a platform", principal="demo-engineer")
    seen = text(engineer)
    for card in ("Write access for healing", "AI use for this connection", "Web address for links"):
        assert card not in seen, card
    assert not [b for b in engineer.button if b.label in ("Save write access", "Allow AI use", "Save web address")]
    assert "A HUMAN ADMIN sets write access, AI use and the web address" in seen
    admin = app_for(url, "Connect a platform", principal="demo-admin")
    for card in ("Write access for healing", "AI use for this connection", "Web address for links"):
        assert card in text(admin), card


def test_connect_page_keeps_technical_notes_folded(api_server):
    url, _ = api_server
    at = app_for(url, "Connect a platform", principal="demo-admin")
    labels = [e.label for e in at.expander]
    assert any(label.startswith("What deleting a connection does") for label in labels), labels
    captions = " ".join(c.value for c in at.caption)
    assert "A value can be an env:VARIABLE_NAME reference" not in captions
    assert "Typed values are encrypted at rest" in captions


def test_pipelines_page_names_missing_write_access_instead_of_no_executor(api_server):
    url, _ = api_server
    at = app_for(url, "Pipelines", principal="demo-admin")
    assert "This platform has no remediation executor" not in text(at)


def test_register_pipeline_names_the_healing_switch_in_words(api_server):
    url, _ = api_server
    at = app_for(url, "Register Pipeline", principal="demo-admin")
    assert any(t.label == "Healing on for this pipeline (HUMAN ADMIN)" for t in at.toggle)


def test_after_an_import_an_engineer_can_ask_an_admin_instead_of_opening_admin_settings(api_server):
    url, _ = api_server
    at = app_for(url, "Connect a platform", principal="demo-engineer")
    fields = {ti.label: ti for ti in at.text_input}
    fields["Name"].set_value("Engineer import")
    fields["Airflow URL"].set_value("http://fake-airflow")
    fields["Username"].set_value("env:UI_TEST_AIRFLOW_USERNAME")
    fields["Password"].set_value("env:UI_TEST_AIRFLOW_PASSWORD")
    next(b for b in at.button if b.label == "Connect").click().run()
    expanders = [e.label for e in at.expander if " task(s) · " in e.label]
    target = next(i for i, label in enumerate(expanders) if label.endswith("· not registered"))
    [b for b in at.button if b.label == "Register this pipeline"][target].click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert any("(healing off)" in s.value for s in at.success)
    labels = [b.label for b in at.button]
    assert "Set up healing" not in labels and "Ask an admin to set up healing" in labels


def test_halt_is_shown_only_to_an_admin(api_server):
    url, _ = api_server
    for who in ("demo-viewer", "demo-engineer", "demo-approver-2"):
        at = app_for(url, "Settings", principal=who)
        assert not [b for b in at.button if b.label.startswith("HALT")], who
    assert [b for b in app_for(url, "Settings", principal="demo-admin").button if b.label.startswith("HALT")]


def test_the_if_you_accept_box_is_gone_once_a_fix_was_reported(tmp_path):
    from demo.scenarios.run_triage import FAILURE_PAYLOADS
    from tests.integration.test_card_diagnose_again import REG, start_server

    url, proc, log = start_server(tmp_path, FAKE_AIRFLOW_SCENARIO="schema_drift")
    try:
        admin, engineer = {"X-Demo-Principal": "demo-admin"}, {"X-Demo-Principal": "demo-engineer"}
        assert httpx.post(f"{url}/pipelines/register", json=REG, headers=admin).status_code == 201
        failure = {"dag_id": "sales_etl", "dag_run_id": "scheduled__2026-10-08T00:00:00+00:00", "state": "failed",
                   **FAILURE_PAYLOADS["schema_drift"]}
        triage = httpx.post(f"{url}/triage", json={"pipeline_id": "sales_etl", "failure": failure}, headers=engineer,
                            timeout=60)
        incident_id = triage.json()["incident_id"]
        before = app_for(url, "Incident Details")
        assert any("Nothing yet" in i.value for i in before.info)  # still useful before a fix is reported
        fixed = httpx.post(f"{url}/incidents/{incident_id}/fix-applied", json={"note": "restored the column"},
                           headers=engineer, timeout=60)
        assert fixed.status_code == 200, fixed.text
        after = app_for(url, "Incident Details")
        assert not any("Nothing yet" in i.value for i in after.info)
        assert any(b.label == "Re-check" for b in after.button)
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


def test_an_engineer_can_ask_an_admin_from_pipelines_when_healing_is_not_on(tmp_path):
    """Third walkthrough (2026-11-02): the checklist names what an admin must do; the engineer can ask from there."""
    from tests.integration.test_card_diagnose_again import REG, start_server

    url, proc, log = start_server(tmp_path)
    try:
        reg = {**REG, "healing_enabled": False}
        assert httpx.post(f"{url}/pipelines/register", json=reg,
                          headers={"X-Demo-Principal": "demo-admin"}).status_code == 201
        ask = "Ask an admin to set up healing"
        engineer = app_for(url, "Pipelines", principal="demo-engineer")
        assert any(b.label == ask for b in engineer.button)
        assert not any(b.label == ask for b in app_for(url, "Pipelines", principal="demo-admin").button)
        assert not any(b.label == ask for b in app_for(url, "Pipelines", principal="demo-viewer").button)
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()
