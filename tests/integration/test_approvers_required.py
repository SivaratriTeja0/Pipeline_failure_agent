"""SPEC L5 / L6 (Phase 1.1): approvers are required for healing, and an accepted approval is never then refused.

Found in a rehearsal: a pipeline saved with healing on and no approvers. An unlisted ADMIN who also held APPROVER
was allowed to approve (ADMIN may approve), but the record said role APPROVER, so policy counted 0 valid
approvals and blocked the plan after the screen had accepted it. Now:

- registration with healing on and no approvers is refused;
- approval is refused while the pipeline lists no approvers (ADMINs too); reject stays available;
- only a listed HUMAN APPROVER approves (SPEC L5, since 2026-10-22): the former ADMIN break-glass path is gone, so
  an unlisted ADMIN is refused, with or without APPROVER; the approval service, policy and live re-validation agree
  for every role combination;
- policy blocks an older registration without approvers (approvers_configured), shown as "healing is off".
"""

import pytest

from core.models.enums import AuditEventType, ExecutionStatus, IncidentState, PrincipalType, Role
from core.remediation.progress import build_progress
from security.auth import create_principal
from tests.integration.test_guided_fix import _plan, accept, card_of, diagnose, guided_api
from tests.remediation.test_healing_units import REG, failed, live_plan, policy_check

E = AuditEventType


def principal(api, name: str, *roles: Role) -> None:
    _, api.tokens[name] = create_principal(api.container.principals, name, PrincipalType.HUMAN, frozenset(roles))


def register(api, **changes):
    reg = api.container.repo.get_pipeline("sales_etl").model_dump(mode="json")
    return api.post("/pipelines/register", who="human-admin", json={**reg, **changes})


def events(api, incident_id, kind):
    return [e for e in api.container.audit_store.for_incident(incident_id) if e.event_type is kind]


def test_healing_on_without_approvers_is_refused_at_registration():
    api, _ = guided_api(live=False)
    refused = register(api, approver_ids=[])
    assert refused.status_code == 422 and "approver" in refused.text
    assert register(api, healing_enabled=False, approver_ids=[]).status_code == 201


def legacy_without_approvers(api) -> None:
    """A registration saved before L5 required approvers, written straight to the repository."""
    reg = api.container.repo.get_pipeline("sales_etl")
    api.container.repo.save_pipeline(reg.model_copy(update={"approver_ids": []}), "legacy")


def test_approval_is_refused_while_no_approvers_are_listed_even_for_an_admin_and_reject_still_works():
    api, _ = guided_api(live=False)
    legacy_without_approvers(api)
    incident_id = diagnose(api)
    solution = card_of(api, incident_id, who="human-admin")
    assert any("no approvers" in reason for reason in solution["healing_off_reasons"])

    remediation_id = solution["card"]["remediation_id"]
    # the ADMIN's card offers "Request approval" (SPEC L5: an ADMIN never approves); the endpoint refuses anyway
    assert solution["card"]["primary_action"]["label"] == "Request approval"
    plan_view = solution["plan"]
    body = {"plan_version": plan_view["plan"]["plan_version"], "displayed_plan_hash": plan_view["server_plan_hash"],
            "conditions_acknowledged": [c["condition_id"] for c in plan_view["plan"]["conditions"]]}
    for who in ("human-admin", "alice"):  # the plain reason first, for everyone
        refused = api.post(f"/remediation/{remediation_id}/approve", who=who, json=body)
        assert refused.status_code == 409 and "no approvers" in refused.text
    assert api.container.store.approvals_for(remediation_id) == []
    assert api.get(f"/remediation/{remediation_id}").json()["plan"]["approval_status"] == "PENDING"
    assert events(api, incident_id, E.APPROVAL_GRANTED) == [] and api.state.clears() == []

    rejected = api.post(f"/remediation/{remediation_id}/reject", who="human-admin", json={"reason": "not now"})
    assert rejected.status_code == 200
    assert api.container.store.get_incident(incident_id).state is IncidentState.REJECTED


@pytest.mark.parametrize("name, roles, listed, outcome, role", [
    ("alice", (Role.ENGINEER, Role.APPROVER), True, "approved", Role.APPROVER),
    ("both-listed", (Role.APPROVER, Role.ADMIN), True, "approved", Role.APPROVER),
    ("both-unlisted", (Role.APPROVER, Role.ADMIN), False, "refused", None),  # the rehearsal's case (was: approved)
    ("human-admin", (Role.ADMIN,), False, "refused", None),  # was: approved under ADMIN break-glass
    ("carol", (Role.APPROVER,), False, "refused", None),
])
def test_approval_service_policy_and_revalidation_agree_for_every_role(name, roles, listed, outcome, role):
    api, _ = guided_api(live=False)
    if name not in api.tokens:
        principal(api, name, *roles)
    approvers = ["alice"] + ([name] if listed and name != "alice" else [])
    assert register(api, approver_ids=approvers).status_code == 201
    incident_id = diagnose(api)
    solution = card_of(api, incident_id, who="alice")
    response = accept(api, solution, who=name)
    remediation_id = solution["card"]["remediation_id"]
    records = api.container.store.approvals_for(remediation_id)

    if outcome == "refused":
        assert response.status_code == 403 and records == []
        return
    assert response.status_code == 200, response.text
    assert [r.role for r in records] == [role]
    # Accepted means it ran: the dry run completed, never "0 valid approvals" at policy or re-validation.
    blocked = events(api, incident_id, E.POLICY_BLOCKED) + events(api, incident_id, E.REVALIDATION_BLOCKED)
    assert blocked == [], [e.payload for e in blocked]
    assert events(api, incident_id, E.EXECUTION_DRY_RUN)
    assert api.get(f"/incidents/{incident_id}/progress").json()["dry_run"] is True


def test_policy_blocks_a_registration_without_approvers():
    assert "approvers_configured" in failed(policy_check(live_plan(), reg=REG.model_copy(update={"approver_ids": []})))
    assert "approvers_configured" not in failed(policy_check(live_plan()))


def test_a_missing_approver_list_is_shown_as_healing_not_configured_not_as_a_safety_failure():
    plan = _plan(execution_status=ExecutionStatus.BLOCKED,
                 block_reason="approvers_configured: pipeline sales_etl lists no approvers")
    progress = build_progress(plan.incident_id, IncidentState.BLOCKED, [], plan)
    assert progress.healing_off is True
    assert "approver" in progress.outcome.what_you_can_do
