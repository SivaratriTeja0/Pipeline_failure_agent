"""SPEC L5 / I22: the approve endpoint itself refuses a plan that policy would block, for every blocking reason,
independent of the UI: HTTP 409 with a plain reason, no approval recorded, nothing added to the audit chain, and the
required approval count never lowered. Settings are changed behind the registration hook where the hook would
otherwise void the plan first (that path is tested in test_registration_changes_after_diagnosis.py)."""

import pytest

from core.models.enums import ActionType
from tests.api_helpers import build_api


def behind_the_hook(api, pipeline_id="sales_etl", **changes) -> None:
    reg = api.container.repo.get_pipeline(pipeline_id)
    api.container.repo.save_pipeline(reg.model_copy(update=changes), "behind-the-hook")


def task_policy_changed(api) -> None:
    reg = api.container.repo.get_pipeline("sales_etl")
    load = reg.policy_for("load").model_copy(update={"idempotent": False})
    behind_the_hook(api, task_policies={**reg.task_policies, "load": load})


CASES = {
    # name: (live, env, registration overrides before triage, change after triage, approver, expected reason)
    # The global switch can be off only in DRY_RUN: the server refuses to start LIVE with it off (SPEC B5).
    "global switch off": (False, {"HEALING_ENABLED": "false"}, {}, None, "alice", "HEALING_ENABLED is false"),
    "pipeline switch off": (True, {}, {}, lambda api: behind_the_hook(api, healing_enabled=False), "alice",
                            "healing is off for pipeline sales_etl"),
    "switch on only after diagnosis": (True, {}, {"healing": False},
                                       lambda api: behind_the_hook(api, healing_enabled=True), "alice",
                                       "when this incident was diagnosed"),
    "action not allowed": (True, {}, {},
                           lambda api: behind_the_hook(api, allowed_actions=[ActionType.RETRY_FAILED_DAG_RUN]),
                           "alice", "RETRY_FAILED_TASK is not in this pipeline's allowed actions"),
    # the L5 check comes first and gives its own plain reason
    "no approvers": (True, {}, {}, lambda api: behind_the_hook(api, approver_ids=[]), "human-admin",
                     "lists no approvers"),
    # the flag set without the halt endpoint, which would block the plan first (see the test below)
    "halted": (True, {}, {}, lambda api: api.container.store.set_halted(True), "alice", "halted by an administrator"),
    "risk raised": (True, {}, {"environment": "development"},
                    lambda api: behind_the_hook(api, environment="production"), "alice", "MEDIUM risk, above its LOW"),
    "task policy changed": (True, {}, {}, task_policy_changed, "alice", "the policy of task(s) load changed"),
}


def audit_length(api) -> int:
    return len(api.container.audit_store.all())


@pytest.mark.parametrize("name", list(CASES))
def test_the_approve_endpoint_refuses_each_blocking_reason_and_records_nothing(name):
    live, env, before, change, approver, reason = CASES[name]
    api = build_api(live=live, env=env)
    before = dict(before)
    healing = before.pop("healing", True)
    assert api.register(healing=healing, **before).status_code == 201
    incident_id = api.triage().json()["incident_id"]
    view = api.plan(incident_id)
    required_before = view["approvals_required"]
    if change is not None:
        change(api)
    view = api.plan(incident_id)
    assert any(reason in r for r in view["approval_blocked_by"]), view["approval_blocked_by"]
    events_before = audit_length(api)

    r = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", who=approver, json=api.approval_body(view))

    assert r.status_code == 409, r.text
    assert reason in r.text  # a plain reason
    assert api.container.store.approvals_for(view["plan"]["remediation_id"]) == []
    assert audit_length(api) == events_before  # nothing recorded in the audit chain
    assert api.plan(incident_id)["approvals_required"] >= required_before  # never lowered
    assert api.get("/audit/verify").json()["valid"] is True
    assert api.state.clears() == []


def test_the_approve_endpoint_refuses_when_a_relied_on_upstream_dependency_is_no_longer_declared():
    from tests.integration.test_declared_upstream import AFTER_FAILURE, SAME_DATE, triage, upstream_api
    from tests.integration.test_guided_fix import card_of

    api = upstream_api(declared=[{"dag_id": "orders_etl"}],
                       runs=[{"logical_date": SAME_DATE, "state": "success", "end_date": AFTER_FAILURE}])
    report, _ = triage(api)
    behind_the_hook(api, upstream_dependencies={})
    solution = card_of(api, report["incident_id"])
    assert any("no longer declared" in r for r in solution["healing_off_reasons"])
    view = solution["plan"]
    events_before = audit_length(api)
    body = {"plan_version": view["plan"]["plan_version"], "displayed_plan_hash": view["server_plan_hash"],
            "conditions_acknowledged": [c["condition_id"] for c in view["plan"]["conditions"]]}
    r = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", who="alice", json=body)
    assert r.status_code == 409 and "no longer declared" in r.text
    assert audit_length(api) == events_before and api.state.clears() == []


def test_the_halt_endpoint_blocks_the_pending_plan_and_approval_is_then_refused():
    api = build_api(live=True)
    incident_id, _ = api.hero_plan()
    view = api.plan(incident_id)
    assert api.post("/admin/healing/halt", who="human-admin", json={"reason": "drill"}).status_code == 200
    after = api.plan(incident_id)
    assert after["plan"]["execution_status"] == "BLOCKED"
    r = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", who="alice", json=api.approval_body(view))
    assert r.status_code == 409 and api.container.store.approvals_for(view["plan"]["remediation_id"]) == []
    assert api.state.clears() == []


def test_with_nothing_blocking_the_same_request_is_accepted():
    api = build_api(live=True)
    incident_id, _ = api.hero_plan()
    view = api.plan(incident_id)
    assert view["approval_blocked_by"] == []
    r = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", who="alice", json=api.approval_body(view))
    assert r.status_code == 200, r.text
