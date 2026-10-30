"""Diagnose again on the Solution card (SPEC Part N re-triage, from Incident Details).

On an incident with no active plan (BLOCKED, REJECTED, EXPIRED or CANCELLED) the card offers Diagnose again to an
ENGINEER or ADMIN. It sends the same request as Failed Runs' "Diagnose <task> again": one POST /triage for this
incident's own pipeline, run and task (the read-only Diagnose path), which the server turns into a new incident that
supersedes this one, or refuses at MAX_HEALING_CYCLES. It never approves, clears or changes a setting.
DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK throughout.
"""

import json
import subprocess
import sys

import httpx
import pytest

from tests.integration.test_servers_start import HERO, REPO, app_for, demo_env, free_port, wait_for

ADMIN, ENGINEER = {"X-Demo-Principal": "demo-admin"}, {"X-Demo-Principal": "demo-engineer"}
REG = {"pipeline_id": "sales_etl", "platform": "airflow", "environment": "production", "healing_enabled": False,
       "allowed_actions": ["RETRY_FAILED_TASK"], "approver_ids": ["demo-engineer"],
       "task_policies": {t: {"task_type": "upsert", "write_mode": "merge", "idempotent": True,
                             "state_mechanism": "none", "concurrency_behavior": "forbid_overlap"}
                         for t in ("extract", "load", "publish")}}
SUPERSEDABLE = {"BLOCKED", "REJECTED", "EXPIRED", "CANCELLED"}


def start_server(tmp, **env_extra):
    port = free_port()
    log = open(tmp / "api.log", "wb")
    env = {**demo_env(tmp, **env_extra), "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": ""}
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "api.main:app", "--port", str(port)], cwd=REPO,
                            env=env, stdout=log, stderr=subprocess.STDOUT)
    url = f"http://127.0.0.1:{port}"
    wait_for(f"{url}/health")
    return url, proc, log


def blocked_by_turning_healing_on(url: str) -> str:
    """Diagnosed with the pipeline's healing off, then an admin turns it on: the plan is voided (SPEC L6, I22)."""
    assert httpx.post(f"{url}/pipelines/register", json=REG, headers=ADMIN).status_code == 201
    triage = httpx.post(f"{url}/triage", json={"pipeline_id": "sales_etl", "failure": HERO}, headers=ENGINEER,
                        timeout=60)
    assert triage.status_code == 201, triage.text
    incident_id = triage.json()["incident_id"]
    assert httpx.post(f"{url}/pipelines/register", json={**REG, "healing_enabled": True},
                      headers=ADMIN).status_code == 201
    assert incident(url, incident_id)["incident_state"] == "BLOCKED"
    return incident_id


def blocked_by_halt(url: str) -> str:
    """Diagnosed with healing on, then an ADMIN halts healing: the plan is BLOCKED and the pipeline's healing setup is
    unchanged, so a re-triage follows the cycle limit (SPEC Part N; a setup change would give the run its own budget)."""
    assert httpx.post(f"{url}/pipelines/register", json={**REG, "healing_enabled": True},
                      headers=ADMIN).status_code == 201
    triage = httpx.post(f"{url}/triage", json={"pipeline_id": "sales_etl", "failure": HERO}, headers=ENGINEER,
                        timeout=60)
    assert triage.status_code == 201, triage.text
    incident_id = triage.json()["incident_id"]
    assert httpx.post(f"{url}/admin/healing/halt", json={"reason": "test"}, headers=ADMIN).status_code == 200
    assert incident(url, incident_id)["incident_state"] == "BLOCKED"
    return incident_id


def incident(url: str, incident_id: str) -> dict:
    return httpx.get(f"{url}/triage/{incident_id}", headers=ENGINEER).json()


@pytest.fixture
def server(tmp_path):
    url, proc, log = start_server(tmp_path)
    try:
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


@pytest.fixture
def requests_sent(monkeypatch):
    """Every HTTP request the UI sends (method, path, JSON body), recorded at the transport."""
    sent: list[tuple[str, str, bytes]] = []
    original = httpx.Client.send

    def record(self, request, *args, **kwargs):
        sent.append((request.method, request.url.path, request.content))
        return original(self, request, *args, **kwargs)

    monkeypatch.setattr(httpx.Client, "send", record)
    return sent


def open_incident(url: str, incident_id: str, principal: str):
    at = app_for(url, "Overview", principal=principal)
    at.session_state["incident_id"] = incident_id
    at.sidebar.radio[0].set_value("Incident Details")
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


@pytest.mark.parametrize("principal", ["demo-engineer", "demo-admin"])
def test_diagnose_again_on_a_blocked_incident_opens_a_new_incident_that_supersedes_it(server, principal,
                                                                                    requests_sent):
    old = blocked_by_turning_healing_on(server)
    at = open_incident(server, old, principal)
    shown = " ".join(w.value for w in at.warning)
    assert "This plan cannot run:" in shown and "diagnose again" in shown  # the server's reason, in full

    requests_sent.clear()
    next(b for b in at.button if b.label == "Diagnose again").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    writes = [(m, p, body) for m, p, body in requests_sent if m != "GET"]
    assert [(m, p) for m, p, _ in writes] == [("POST", "/triage")]  # exactly one, and only the Diagnose request
    sent = json.loads(writes[0][2])
    report = incident(server, old)
    assert sent == {"pipeline_id": "sales_etl",
                    "airflow_ref": {"dag_run_id": report["platform_run_id"], "task_id": report["task_id"]}}

    assert report["incident_state"] == "SUPERSEDED"
    new = at.session_state["incident_id"]
    assert new != old and incident(server, new)["incident_state"] == "AWAITING_APPROVAL"
    assert at.sidebar.radio[0].value == "Incident Details"
    # the new incident is diagnosed under the new settings, so its plan can be approved (through the normal path)
    # (an ADMIN never approves, SPEC L5: the admin's card asks the approvers instead)
    label = "Request approval" if principal == "demo-admin" else "Accept & fix"
    assert next(b for b in at.button if b.label == label).disabled is False


@pytest.mark.parametrize("principal", ["demo-viewer", "demo-approver-2"])
def test_diagnose_again_is_not_offered_without_engineer_or_admin(server, principal, requests_sent):
    old = blocked_by_turning_healing_on(server)
    requests_sent.clear()  # the setup above registers and triages; only the UI's requests count
    at = open_incident(server, old, principal)
    assert not [b for b in at.button if b.label == "Diagnose again"]
    assert {m for m, _, _ in requests_sent} == {"GET"}


def test_diagnose_again_is_not_offered_while_the_incident_has_an_active_plan(server):
    assert httpx.post(f"{server}/pipelines/register", json={**REG, "healing_enabled": True},
                      headers=ADMIN).status_code == 201
    triage = httpx.post(f"{server}/triage", json={"pipeline_id": "sales_etl", "failure": HERO}, headers=ENGINEER,
                        timeout=60)
    incident_id = triage.json()["incident_id"]
    assert incident(server, incident_id)["incident_state"] not in SUPERSEDABLE
    at = open_incident(server, incident_id, "demo-engineer")
    assert not [b for b in at.button if b.label == "Diagnose again"]


def test_diagnose_again_refused_at_the_cycle_limit_shows_the_reason_and_opens_nothing(tmp_path, requests_sent):
    url, proc, log = start_server(tmp_path, MAX_HEALING_CYCLES="1")
    try:
        old = blocked_by_halt(url)  # no healing setup change, so the cycle limit applies (SPEC Part N)
        at = open_incident(url, old, "demo-engineer")
        assert not [b for b in at.button if b.label == "Diagnose again"]  # not offered: the server would refuse
        assert any("Diagnose again is not offered" in c.value and "MAX_HEALING_CYCLES=1" in c.value
                   for c in at.caption), [c.value for c in at.caption]
        assert incident(url, old)["incident_state"] == "BLOCKED"  # not superseded; no new incident
        assert at.session_state["incident_id"] == old
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()
