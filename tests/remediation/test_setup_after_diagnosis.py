"""SPEC Part N "Healing set up after the diagnosis", C12, L5 (reject) and Part P (the card), found in the new-user
walkthrough: a deployment's first failures are diagnosed before healing is set up, and must not stay stuck.

Each test is a LIVE deployment whose pipeline is imported through Connect a platform and first diagnosed before write
access (and, unless said otherwise, healing) is set up, as a new customer does."""

from core.models.enums import AuditEventType, IncidentState
from tests.api_helpers import IMPORT_ANSWER, LISTED, LIVE_HOST, LIVE_READER, LIVE_WRITER, build_api, pid
from core.models.enums import PrincipalType, Role
from tests.healing_helpers import HERO_RUN

ADMIN, ENGINEER = "human-admin", "human-engineer"
HEALING_NOT_SET_UP = "A rerun would likely fix this, but healing is not set up for this pipeline yet."


def connected(api) -> str:
    created = api.post("/airflow-connections", who=ENGINEER, json={
        "name": "Customer Airflow", "base_url": LIVE_HOST, "environment": "production", **LIVE_READER})
    assert created.status_code == 201, created.text
    cid = created.json()["connection_id"]
    tasks = {d["pipeline_id"]: d["task_ids"] for d in api.get(f"/airflow-connections/{cid}/dags").json()["dags"]}
    imported = api.post(f"/airflow-connections/{cid}/pipelines", who=ENGINEER, json={
        "pipeline_id": "sales_etl", "answers": {t: IMPORT_ANSWER for t in tasks["sales_etl"]}})
    assert imported.status_code == 201, imported.text
    api.connection_id = cid
    return cid


def set_healing(api, *, on: bool = True, approvers=None) -> None:
    reg = api.get("/pipelines/sales_etl", who=ADMIN).json()
    body = {k: reg[k] for k in ("pipeline_id", "platform", "environment", "task_policies", "connection_id")
            if k in reg}
    body.update(healing_enabled=on, allowed_actions=["RETRY_FAILED_TASK"] if on else [],
                approver_ids=LISTED if approvers is None else approvers)
    saved = api.post("/pipelines/register", who=ADMIN, json=body)
    assert saved.status_code == 201, saved.text


def save_write_access(api, cid: str) -> None:
    saved = api.client.put(f"/airflow-connections/{cid}/write-credentials", headers=api.h(ADMIN),
                           json={"token": None, **LIVE_WRITER})
    assert saved.status_code == 200, saved.text
    checked = api.post(f"/airflow-connections/{cid}/test-write", who=ADMIN)
    assert checked.status_code == 200 and checked.json()["status"] == "verified", checked.text


def diagnose(api) -> dict:
    r = api.post("/triage", who=ENGINEER, json={"pipeline_id": "sales_etl",
                                                "airflow_ref": {"dag_run_id": HERO_RUN, "task_id": "load"}})
    assert r.status_code in (200, 201), r.text
    return r.json()


def state(api, incident_id: str) -> IncidentState:
    return api.container.store.get_incident(incident_id).state


def first_diagnosis_before_setup(*, healing_already_on: bool = False):
    api = build_api(live=True)
    cid = connected(api)
    if healing_already_on:
        set_healing(api)
    first = diagnose(api)["incident_id"]
    assert state(api, first) is IncidentState.MANUAL_FIX_REQUIRED  # no write access: no executor yet
    return api, cid, first


def approve(api, incident_id: str):
    view = api.plan(incident_id)
    return api.post(f"/remediation/{view['plan']['remediation_id']}/approve", who=pid(PrincipalType.HUMAN, Role.APPROVER),
                    json=api.approval_body(view))


def test_card_says_healing_not_set_up_instead_of_a_manual_fix():
    api, _, first = first_diagnosis_before_setup()
    card = api.get(f"/incidents/{first}/solution").json()["card"]
    assert card["headline"] == HEALING_NOT_SET_UP
    steps = " ".join(s["text"] for s in card["steps"])
    assert "healing checklist on Pipelines" in steps and "Ask an admin to set up healing" in steps
    assert "Diagnose again" in steps and "only if it is safe" in steps
    assert "DNS" not in steps and "firewall" not in steps  # not a cause a person must fix
    assert api.container.store.get_incident(first).state is IncidentState.MANUAL_FIX_REQUIRED  # class unchanged


def test_healing_set_up_after_diagnosis_allows_diagnose_again_with_its_own_budget():
    api, cid, first = first_diagnosis_before_setup()
    assert diagnose(api)["incident_id"] == first  # nothing changed yet: deduplicates
    save_write_access(api, cid)
    set_healing(api)
    second = diagnose(api)
    new = second["incident_id"]
    assert new != first and not second.get("retriage_refused"), second
    assert state(api, first) is IncidentState.SUPERSEDED
    record = api.container.store.get_incident(new)
    assert record.supersedes == first and record.investigation_cycle == 1  # its own budget
    assert state(api, new) is IncidentState.AWAITING_APPROVAL
    approved = approve(api, new)
    assert approved.status_code == 200, approved.text
    assert state(api, new) is IncidentState.RESOLVED
    assert len(api.state.clears()) == 1


def test_a_pending_plan_diagnosed_before_setup_is_blocked_then_diagnosed_again():
    """The walkthrough's path: the fix-applied re-check proposed a plan under the diagnosis-time settings."""
    api, cid, first = first_diagnosis_before_setup()
    save_write_access(api, cid)
    set_healing(api)
    attested = api.post(f"/incidents/{first}/fix-applied", who=ENGINEER, json={"note": "the database is back"})
    assert attested.status_code == 200, attested.text
    pending = [p for p in api.container.store.plans_for_incident(first) if p.approval_status.value == "PENDING"]
    second = diagnose(api)
    assert second["incident_id"] != first and not second.get("retriage_refused"), second
    for plan in pending:
        blocked = api.container.store.get_plan(plan.remediation_id)
        assert blocked.execution_status.value == "BLOCKED"
        assert blocked.block_reason == "healing setup changed; diagnosed again"
    assert state(api, first) is IncidentState.SUPERSEDED
    assert api.container.store.get_incident(second["incident_id"]).investigation_cycle == 1
    assert approve(api, second["incident_id"]).status_code == 200


def test_write_access_saved_after_diagnosis_counts_as_a_setup_change():
    api, cid, first = first_diagnosis_before_setup(healing_already_on=True)
    assert diagnose(api)["incident_id"] == first  # registration unchanged, no write access yet: deduplicates
    save_write_access(api, cid)
    second = diagnose(api)
    assert second["incident_id"] != first and state(api, first) is IncidentState.SUPERSEDED
    assert api.container.store.get_incident(second["incident_id"]).investigation_cycle == 1


def test_diagnose_again_after_setup_needs_a_change_and_nothing_approved_or_executed():
    api, cid, first = first_diagnosis_before_setup()
    save_write_access(api, cid)
    set_healing(api)
    new = diagnose(api)["incident_id"]
    assert diagnose(api)["incident_id"] == new  # no further change: the new incident deduplicates
    assert approve(api, new).status_code == 200  # executed and resolved
    set_healing(api, approvers=[pid(PrincipalType.HUMAN, Role.APPROVER)])  # a later change ...
    orchestrator = api.container.orchestrator_for_incident(new)
    assert not orchestrator.setup_retriage_allowed(new)  # ... never reopens a chain that was approved or executed
    assert orchestrator.retriage_check(new) == (False, "")
    events = [e.event_type for e in api.container.audit_store.for_incident(first)]
    assert AuditEventType.INCIDENT_SUPERSEDED in events


def test_reject_allowed_to_an_approver_listed_now_when_none_was_listed_at_diagnosis():
    api = build_api()  # DRY_RUN, the env-configured FAKE AIRFLOW: a plan is proposed though healing is off
    assert api.register(healing=False, approver_ids=[]).status_code == 201
    incident_id = api.triage().json()["incident_id"]
    view = api.plan(incident_id)
    rid = view["plan"]["remediation_id"]
    assert api.register(healing=False, approver_ids=["carol"]).status_code == 201  # carol listed only now
    unlisted = api.post(f"/remediation/{rid}/reject", who="alice", json={"reason": "no"})
    assert unlisted.status_code == 403, unlisted.text  # alice is listed nowhere: still refused
    rejected = api.post(f"/remediation/{rid}/reject", who="carol", json={"reason": "made before healing was set up"})
    assert rejected.status_code == 200, rejected.text
    assert state(api, incident_id) is IncidentState.REJECTED
