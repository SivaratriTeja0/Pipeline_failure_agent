"""Plans created before the L1/L10 conditions existed are regenerated, never approved under their old conditions.

An unexecuted plan whose code-generated conditions (L1 inferred basis, L10 fix confirmation) differ from what its
cause-cleared evidence requires today is revised by the system to a new version (new hash, approvals void) before
anyone can approve it, and again before execution. A plan resting on evidence that fails its integrity check
cannot be approved at all. Plans that are already current are untouched.
"""

from core.models.auth import Principal
from core.models.enums import AuditEventType, PrincipalType, Role
from core.models.remediation import RemediationPlan, compute_plan_hash
from core.remediation.classification import INFERRED_CONDITION_ID
from core.remediation.conditions import CODE_CONDITION_RULES
from core.remediation.fix_confirmation import FIX_CONFIRMED_CONDITION_ID
from tests.integration.test_evidence_integrity import _tamper
from tests.integration.test_guided_fix import card_of, diagnose, guided_api
from tests.remediation.test_fix_confirmation_dates import code_bug_incident, later_run, recheck

OLD_L1_TEXT = ("The cause is inferred to have cleared from other tasks sharing pool 'warehouse_pool'; the failed task "
               "itself has not run successfully since.")


def current_plan(api, remediation_id) -> RemediationPlan:
    return api.container.store.get_plan(remediation_id)


def make_old(api, plan: RemediationPlan, conditions) -> RemediationPlan:
    """Persist the plan as it would have been stored before the new conditions existed."""
    old = plan.model_copy(update={"conditions": conditions})
    api.container.store.save_plan(old)
    return old


def approve(api, plan: RemediationPlan, who="alice"):
    body = {"plan_version": plan.plan_version, "displayed_plan_hash": compute_plan_hash(plan),
            "conditions_acknowledged": [c.condition_id for c in plan.conditions]}
    return api.post(f"/remediation/{plan.remediation_id}/approve", who=who, json=body)


def revisions(api, incident_id):
    return [e for e in api.container.audit_store.for_incident(incident_id)
            if e.event_type is AuditEventType.PLAN_REVISED]


def hero_plan(api):
    incident_id = diagnose(api)
    plan = RemediationPlan.model_validate(card_of(api, incident_id)["plan"]["plan"])
    return incident_id, plan


def test_a_plan_missing_the_inferred_condition_is_regenerated_before_approval():
    api, _ = guided_api(live=False)
    incident_id, plan = hero_plan(api)
    old = make_old(api, plan, [c for c in plan.conditions if c.condition_id != INFERRED_CONDITION_ID])
    refused = approve(api, old)
    assert refused.status_code == 409 and "regenerated" in refused.text
    new = current_plan(api, plan.remediation_id)
    assert new.plan_version == old.plan_version + 1 and compute_plan_hash(new) != compute_plan_hash(old)
    assert {c.condition_id: c.text for c in new.conditions}[INFERRED_CONDITION_ID] == \
        {c.condition_id: c.text for c in plan.conditions}[INFERRED_CONDITION_ID]
    rev = revisions(api, incident_id)[-1]
    assert rev.actor == "SYSTEM" and rev.payload["fields"] == ["conditions"]
    assert not api.container.store.approvals_for(plan.remediation_id) or all(
        a.plan_version != new.plan_version for a in api.container.store.approvals_for(plan.remediation_id))
    assert api.state.clears() == []
    assert approve(api, new).status_code == 200  # the regenerated plan is approved with every condition ticked


def test_a_plan_with_the_old_untruthful_wording_is_regenerated():
    api, _ = guided_api(live=False)
    _, plan = hero_plan(api)
    old = make_old(api, plan, [c.model_copy(update={"text": OLD_L1_TEXT}) if c.condition_id == INFERRED_CONDITION_ID
                               else c for c in plan.conditions])
    assert approve(api, old).status_code == 409
    texts = {c.condition_id: c.text for c in current_plan(api, plan.remediation_id).conditions}
    assert texts[INFERRED_CONDITION_ID] != OLD_L1_TEXT and "has not run successfully since" not in texts[INFERRED_CONDITION_ID]


def test_a_fix_rerun_plan_missing_the_l10_condition_is_regenerated():
    api, incident_id = code_bug_incident()
    later_run(api)
    plan = current_plan(api, recheck(api, incident_id)["plan_id"])
    assert FIX_CONFIRMED_CONDITION_ID in {c.condition_id for c in plan.conditions}
    old = make_old(api, plan, [c for c in plan.conditions if c.condition_id != FIX_CONFIRMED_CONDITION_ID])
    assert approve(api, old).status_code == 409
    assert FIX_CONFIRMED_CONDITION_ID in {c.condition_id for c in current_plan(api, plan.remediation_id).conditions}


def test_a_current_plan_is_approved_without_regeneration():
    api, _ = guided_api(live=False)
    incident_id, plan = hero_plan(api)
    before = len(revisions(api, incident_id))
    assert approve(api, current_plan(api, plan.remediation_id)).status_code == 200
    assert len(revisions(api, incident_id)) == before


def test_rerun_safety_conditions_are_kept_when_regenerating():
    api, _ = guided_api(live=False)
    _, plan = hero_plan(api)
    from core.models.remediation import PlanCondition
    r7 = PlanCondition(condition_id="cond-R7", text="Confirm no concurrent run.", source_rule="R7",
                       machine_check="no_concurrent_run")
    old = make_old(api, plan, [r7])
    assert approve(api, old).status_code == 409
    ids = {c.condition_id for c in current_plan(api, plan.remediation_id).conditions}
    assert ids == {"cond-R7", INFERRED_CONDITION_ID}
    assert all(c.source_rule in CODE_CONDITION_RULES or c.source_rule == "R7"
               for c in current_plan(api, plan.remediation_id).conditions)


def test_a_human_edit_keeps_the_code_conditions_and_cannot_supply_or_rewrite_them():
    from actions.approval.service import ApprovalError
    from core.models.remediation import PlanCondition

    api, _ = guided_api(live=False)
    incident_id, plan = hero_plan(api)
    orch = api.container.orchestrator_for_incident(incident_id)
    alice = Principal(principal_id="alice", principal_type=PrincipalType.HUMAN,
                      roles=frozenset({Role.ENGINEER, Role.APPROVER}), auth_method="token")
    extra = PlanCondition(condition_id="cond-manual", text="Tell the data team first.", source_rule="MANUAL")
    revised = orch.revise(plan.remediation_id, alice, {"conditions": [extra]})
    ids = {c.condition_id: c.text for c in revised.conditions}
    assert set(ids) == {"cond-manual", INFERRED_CONDITION_ID}
    assert ids[INFERRED_CONDITION_ID] == {c.condition_id: c.text for c in plan.conditions}[INFERRED_CONDITION_ID]
    forged = PlanCondition(condition_id=INFERRED_CONDITION_ID, text="Nothing to check.", source_rule="L1.inferred_basis")
    try:
        orch.revise(plan.remediation_id, alice, {"conditions": [forged]})
        raise AssertionError("a person must not be able to write a code-generated condition")
    except ApprovalError as exc:
        assert "generated by code" in str(exc)


def test_a_plan_resting_on_tampered_evidence_cannot_be_approved():
    api, _ = guided_api(live=False)
    incident_id, plan = hero_plan(api)
    _tamper(api, incident_id, plan.cause_cleared_evidence_ids[0], description="edited in the database")
    refused = approve(api, current_plan(api, plan.remediation_id))
    assert refused.status_code == 409 and "integrity" in refused.text
    after = current_plan(api, plan.remediation_id)
    assert after.plan_version == plan.plan_version and after.approval_status.value == "PENDING"
    assert api.container.store.approvals_for(plan.remediation_id) == [] and api.state.clears() == []


def test_a_plan_approved_under_old_conditions_is_regenerated_not_executed():
    """Defense in depth: an approval recorded before the check existed never leads to execution."""
    api, _ = guided_api(live=True)
    incident_id, plan = hero_plan(api)
    old = make_old(api, plan, [c for c in plan.conditions if c.condition_id != INFERRED_CONDITION_ID])
    orch = api.container.orchestrator_for_incident(incident_id)
    body = {"plan_version": old.plan_version, "displayed_plan_hash": compute_plan_hash(old),
            "conditions_acknowledged": [c.condition_id for c in old.conditions]}
    alice = Principal(principal_id="alice", principal_type=PrincipalType.HUMAN,
                      roles=frozenset({Role.ENGINEER, Role.APPROVER}), auth_method="token")
    orch.approvals.approve(old.remediation_id, alice, body)  # as an approval made before this commit
    assert current_plan(api, plan.remediation_id).approval_status.value == "APPROVED"
    outcome = orch.execute(plan.remediation_id)
    after = current_plan(api, plan.remediation_id)
    assert after.plan_version == old.plan_version + 1 and after.approval_status.value == "PENDING"
    assert after.execution_status.value == "NOT_EXECUTED" and api.state.clears() == []
    assert outcome.execution is None
