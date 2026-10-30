"""SPEC Part N / C12 / L6 / I20: re-triage of a failed run supersedes an incident that has no active plan.

Named tests (I20):
- a legacy pending plan (evidence with no recorded digest) re-triaged: the plan is BLOCKED, the old incident is
  SUPERSEDED, and a new, approvable incident with digested, freshly collected evidence opens;
- healing off, then enabled, then re-triage: a new incident with a new plan;
- repeated re-triage cannot create unlimited incidents (refused beyond MAX_HEALING_CYCLES across the chain);
- a superseded incident's plan never executes;
- an open incident still deduplicates.
Also: only an explicit re-triage (POST /triage, Diagnose) supersedes; the webhook and poller never do.
"""

import pytest

from api.orchestrator import HealingOrchestrator
from core.evidence.integrity import IntegrityStatus, check_integrity, recorded_digests
from core.models.enums import AuditEventType
from tests.integration.test_guided_fix import RUN, accept, card_of, diagnose, guided_api


def triage(api) -> dict:
    r = api.post("/triage", json={"pipeline_id": "sales_etl", "airflow_ref": {"dag_run_id": RUN, "task_id": "load"}})
    assert r.status_code == 201, r.text
    return r.json()


def state(api, incident_id) -> str:
    return api.container.store.get_incident(incident_id).state.value


def events(api, incident_id, kind):
    return [e for e in api.container.audit_store.for_incident(incident_id) if e.event_type is kind]


def set_healing(api, on: bool) -> None:
    reg = api.get("/pipelines/sales_etl").json()
    reg["healing_enabled"] = on
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201


def blocked_by_healing_off(api) -> str:
    """Diagnose while pipeline healing is off. Approval is refused (SPEC L5, I22; nothing runs); turning healing on
    then voids the stale plan (I22), so the incident is BLOCKED; healing is switched off again."""
    incident_id = diagnose(api)
    refused = accept(api, card_of(api, incident_id))
    assert refused.status_code == 409 and "healing is off" in refused.text
    set_healing(api, True)
    assert state(api, incident_id) == "BLOCKED"
    set_healing(api, False)
    return incident_id


def test_legacy_pending_plan_retriage_gives_a_new_approvable_incident(monkeypatch):
    api, _ = guided_api(live=False)
    monkeypatch.setattr(HealingOrchestrator, "_record_evidence_digests", lambda self, incident_id: None)
    old_id = diagnose(api)  # stored the way data stored before digests existed is
    old_plan = card_of(api, old_id)["plan"]["plan"]
    monkeypatch.undo()
    assert accept(api, card_of(api, old_id)).status_code == 409  # cannot be approved: unverifiable evidence

    result = triage(api)
    new_id = result["incident_id"]
    assert new_id != old_id and result["deduplicated"] is None and result["supersedes"] == old_id
    assert state(api, old_id) == "SUPERSEDED"
    assert api.get(f"/remediation/{old_plan['remediation_id']}").json()["plan"]["execution_status"] == "BLOCKED"
    old_rec, new_rec = api.container.store.get_incident(old_id), api.container.store.get_incident(new_id)
    assert old_rec.superseded_by == new_id and new_rec.supersedes == old_id
    assert new_rec.investigation_cycle == old_rec.investigation_cycle + 1
    # fresh, digested evidence: nothing copied from the old incident, all of it verifiable
    assert {e.evidence_id for e in new_rec.evidence}.isdisjoint({e.evidence_id for e in old_rec.evidence})
    status = check_integrity(new_rec.evidence, recorded_digests(api.container.audit.events(new_id)))
    assert new_rec.evidence and set(status.values()) == {IntegrityStatus.OK}
    assert events(api, old_id, AuditEventType.INCIDENT_SUPERSEDED) and events(api, new_id, AuditEventType.INCIDENT_SUPERSEDED)
    assert accept(api, card_of(api, new_id)).status_code == 200  # approvable
    assert api.state.clears() == []  # DRY_RUN; and the old plan never ran


def test_healing_off_then_enabled_then_retriage_gives_a_new_plan():
    api, _ = guided_api(live=False)
    set_healing(api, False)
    old_id = blocked_by_healing_off(api)
    set_healing(api, True)
    new_id = triage(api)["incident_id"]
    assert new_id != old_id and state(api, old_id) == "SUPERSEDED"
    solution = card_of(api, new_id)
    assert solution["plan"]["plan"]["approval_status"] == "PENDING" and solution["healing_off_reasons"] == []
    assert accept(api, solution).status_code == 200
    progress = api.get(f"/incidents/{new_id}/progress").json()
    assert progress["dry_run"] is True and progress["outcome"]["title"].startswith("Dry run complete")


def test_repeated_retriage_cannot_create_unlimited_incidents():
    api, _ = guided_api(live=False)
    set_healing(api, False)
    first = blocked_by_healing_off(api)
    second = triage(api)["incident_id"]  # cycle 2 of MAX_HEALING_CYCLES=2
    assert second != first
    assert accept(api, card_of(api, second)).status_code == 409  # healing off: approval refused
    # An ADMIN halt blocks the plan without changing the healing setup, so the cycle limit applies (a setup change
    # would give the run its own budget once: tests/remediation/test_setup_after_diagnosis.py).
    assert api.post("/admin/healing/halt", who="human-admin", json={"reason": "test"}).status_code == 200
    assert state(api, second) == "BLOCKED"
    for _ in range(3):
        refused = triage(api)
        assert refused["incident_id"] == second and refused["retriage_refused"] is True
        assert "MAX_HEALING_CYCLES" in refused["reason"]
    assert len([i for i in api.get("/incidents").json() if i["execution_id"] == RUN]) == 2
    assert len(events(api, second, AuditEventType.RETRIAGE_REFUSED)) == 3


def test_a_superseded_incidents_plan_never_executes():
    api, _ = guided_api(live=True)
    incident_id = diagnose(api)
    plan = card_of(api, incident_id)["plan"]["plan"]
    assert api.post(f"/remediation/{plan['remediation_id']}/reject", who="alice",
                    json={"reason": "not now"}).status_code == 200
    new_id = triage(api)["incident_id"]
    assert state(api, incident_id) == "SUPERSEDED" and new_id != incident_id
    orch = api.container.orchestrator_for_incident(incident_id)
    orch.execute(plan["remediation_id"])
    body = {"plan_version": plan["plan_version"], "displayed_plan_hash": card_of(api, new_id)["plan"]["server_plan_hash"],
            "conditions_acknowledged": [c["condition_id"] for c in plan["conditions"]]}
    assert api.post(f"/remediation/{plan['remediation_id']}/approve", who="alice", json=body).status_code in (409, 410)
    assert api.get(f"/remediation/{plan['remediation_id']}").json()["plan"]["executed"] is False
    assert api.state.clears() == []


@pytest.mark.parametrize("setup", ["awaiting_approval", "manual_fix"])
def test_an_open_incident_still_deduplicates(setup):
    if setup == "manual_fix":
        from tests.integration.test_guided_fix import TYPE_ERROR, concluded, set_error
        api, _ = guided_api(provider=concluded("CODE_LOGIC_BUG", "unhandled_case"))
        set_error(api, TYPE_ERROR)
    else:
        api, _ = guided_api(live=False)
    first = diagnose(api)
    again = triage(api)
    assert again["incident_id"] == first and again["deduplicated"] == "DUPLICATE"
    assert not events(api, first, AuditEventType.INCIDENT_SUPERSEDED)


def test_the_webhook_never_supersedes():
    """Automatic intake must not undo a person's decision (a rejection, a block) by re-triaging on every sweep."""
    api, _ = guided_api(live=False)
    set_healing(api, False)
    old_id = blocked_by_healing_off(api)
    failure = api.container.orchestrator_for_incident(old_id).adapter.failure_payload("sales_etl", RUN, "load")
    r = api.client.post("/webhooks/failure", json=failure)
    assert r.status_code == 202 and r.json()["incident_id"] == old_id and r.json()["deduplicated"] == "DUPLICATE"
    assert state(api, old_id) == "BLOCKED"


def test_failed_runs_offers_diagnose_again_only_when_a_new_incident_would_open():
    api, cid = guided_api(live=False)
    set_healing(api, False)

    def row():
        return next(i for i in api.get(f"/airflow-connections/{cid}/failed-runs").json()["items"]
                    if i["dag_run_id"] == RUN)

    first = diagnose(api)
    assert row()["latest_incident_id"] == first and row()["can_retriage"] is False  # pending plan: still open
    assert accept(api, card_of(api, first)).status_code == 409  # healing off: approval refused, still open
    assert row()["can_retriage"] is False
    set_healing(api, True)  # voids the stale plan (I22)
    assert row()["latest_state"] == "BLOCKED" and row()["can_retriage"] is True
    second = triage(api)["incident_id"]
    after = row()
    assert after["latest_incident_id"] == second and after["latest_state"] == "AWAITING_APPROVAL"
    assert after["can_retriage"] is False and set(after["incident_ids"]) >= {first}


def test_cycle_limit_counts_executions_across_the_chain(monkeypatch):
    from actions.store import ExecutionRecord
    from core.models.enums import ExecutionMode

    api, _ = guided_api(live=False)
    set_healing(api, False)
    old_id = blocked_by_healing_off(api)
    new_id = triage(api)["incident_id"]
    store = api.container.store
    earlier = ExecutionRecord(action_execution_id="x1", remediation_id="r-old", incident_id=old_id, dag_id="sales_etl",
                              idempotency_key="k1", execution_mode=ExecutionMode.LIVE, queued_at=api.clock())
    monkeypatch.setattr(store, "executions", lambda: [earlier])
    assert store.executions_for_incident(new_id) == 0
    assert store.executions_for_chain(new_id) == 1  # the superseded incident's execution counts
