"""SPEC A8, L5, L6, L7, Part Q, I25: only active HUMAN principals that hold APPROVER and are listed for the pipeline
(at diagnosis and now) may approve, in every mode, DRY_RUN included. The ADMIN role is never a ground for approval.

- approver_ids may list only enabled HUMAN APPROVERs; anything else is refused at registration, and an approver who
  lost APPROVER since is refused at approval;
- an approval recorded under the former ADMIN break-glass rule does not count at policy or the live re-check;
- an ADMIN can still reject, cancel and halt; an ADMIN may add themselves only while holding APPROVER: audited
  (APPROVERS_CHANGED, self_added) with one "approver self-added" notice naming who, which pipeline and when;
- an approver added after the diagnosis cannot approve that incident, and is told to diagnose the run again;
- HIGH risk: two approvals count as two only from distinct people as far as the server can tell (not both given
  APPROVER by the same principal; neither created or gave APPROVER to the other); CLI grants are the operator's (A8);
- every principal change, through the API or the CLI, is audited without a password or token.
"""

import json

import pytest

from actions.approval.service import ForbiddenError, PlanStateError
from core.models.enums import ApprovalDecision, ApprovalStatus, AuditEventType, PrincipalType, Role
from core.models.remediation import ApprovalRecord, compute_plan_hash
from security.auth import OPERATOR_CLI, create_principal
from tests.api_helpers import build_api
from tests.healing_helpers import build

E = AuditEventType
ADDED_AFTER = "You were added as an approver after this diagnosis: diagnose the run again to approve."


def never_cleared(h) -> None:
    assert h.clears() == [], [r.body for r in h.clears()]


def register(api, who="human-admin", **changes):
    reg = api.container.repo.get_pipeline("sales_etl").model_dump(mode="json")
    return api.post("/pipelines/register", who=who, json={**reg, **changes})


def principal(api, name, *roles, ptype=PrincipalType.HUMAN, created_by=OPERATOR_CLI):
    _, api.tokens[name] = create_principal(api.container.principals, name, ptype, frozenset(roles),
                                           created_by=created_by)


def events(api, key, kind):
    return [e for e in api.container.audit_store.for_incident(key) if e.event_type is kind]


def pending(api, incident_id):
    view = api.plan(incident_id)
    return view["plan"]["remediation_id"], api.approval_body(view)


# ---------------------------------------------------------------- who may approve


def test_I25_an_unlisted_admin_cannot_approve_and_nothing_is_recorded():
    api = build_api()
    incident_id, view = api.hero_plan()
    rid = view["plan"]["remediation_id"]
    refused = api.post(f"/remediation/{rid}/approve", who="human-admin", json=api.approval_body(view))
    assert refused.status_code == 403 and "ADMIN role does not allow approving" in refused.text
    assert api.container.store.approvals_for(rid) == [] and api.state.clears() == []


def test_I25_an_admin_holding_approver_but_unlisted_cannot_approve():
    api = build_api()
    principal(api, "both", Role.APPROVER, Role.ADMIN)
    incident_id, view = api.hero_plan()
    rid = view["plan"]["remediation_id"]
    assert api.post(f"/remediation/{rid}/approve", who="both", json=api.approval_body(view)).status_code == 403
    assert api.container.store.approvals_for(rid) == []


def test_I25_a_listed_human_approver_can_approve():
    api = build_api()
    incident_id, view = api.hero_plan()
    accepted = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", who="human-approver",
                        json=api.approval_body(view))
    assert accepted.status_code == 200 and accepted.json()["decided_by"] == "human-approver"


@pytest.mark.parametrize("who, setup, reason", [
    ("nobody-here", None, "unknown"),
    ("gone", lambda api: (principal(api, "gone", Role.APPROVER),
                          api.container.principals.update("gone", disabled=True, by=OPERATOR_CLI)), "disabled"),
    ("service-approver", None, "SERVICE"),
    ("human-engineer", None, "does not hold APPROVER"),
    ("human-admin", None, "does not hold APPROVER"),
])
def test_I25_a_registration_listing_anything_but_an_enabled_human_approver_is_refused(who, setup, reason):
    api = build_api()
    api.register()
    if setup:
        setup(api)
    before = api.container.repo.get_pipeline("sales_etl")
    refused = register(api, approver_ids=["alice", who])
    assert refused.status_code == 422 and who in refused.text and reason in refused.text, refused.text
    assert api.container.repo.get_pipeline("sales_etl") == before


def test_I25_an_approver_who_lost_approver_since_being_listed_is_refused_at_approval():
    api = build_api()
    incident_id, view = api.hero_plan()
    api.container.principals.update("human-approver", roles=frozenset({Role.VIEWER}), by=OPERATOR_CLI)
    refused = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", who="human-approver",
                       json=api.approval_body(view))
    assert refused.status_code == 403 and api.container.store.approvals_for(view["plan"]["remediation_id"]) == []


def test_I25_the_rules_apply_in_dry_run_too():
    api = build_api()  # DRY_RUN
    assert api.container.settings.healing_execution_mode.value == "DRY_RUN"
    incident_id, view = api.hero_plan()
    rid = view["plan"]["remediation_id"]
    assert api.post(f"/remediation/{rid}/approve", who="human-admin", json=api.approval_body(view)).status_code == 403


def test_I25_a_former_break_glass_approval_never_counts_and_the_plan_is_blocked():
    h = build()
    plan = h.plan
    h.store.add_approval(ApprovalRecord(
        approval_id="apr-breakglass", remediation_id=plan.remediation_id, plan_version=plan.plan_version,
        plan_hash=compute_plan_hash(plan), decision=ApprovalDecision.APPROVED, decided_by="root", role=Role.ADMIN,
        decided_at=h.clock(), conditions_acknowledged=[c.condition_id for c in plan.conditions],
        expires_at=plan.expires_at, connection_id=h.write_access.connection_id, credential_version=1,
        credential_fingerprint=h.write_access.binding.fingerprint))
    from actions.lifecycle import Lifecycle
    from actions.store import revalidated
    from core.models.enums import IncidentState

    h.store.save_plan(revalidated(plan, approval_status=ApprovalStatus.APPROVED, approved_by=["root"],
                                  approved_at=h.clock()))  # as a plan approved under the former rule was
    Lifecycle(h.store, h.audit).move(plan.incident_id, IncidentState.APPROVED, reason="approved (former rule)",
                                     remediation_id=plan.remediation_id)
    out = h.orch.execute(plan.remediation_id)
    assert out.execution.outcome == "BLOCKED" and "approvals_sufficient" in out.execution.detail
    never_cleared(h)


def test_I25_an_admin_can_still_reject_cancel_and_halt():
    api = build_api()
    _, view = api.hero_plan()
    rid = view["plan"]["remediation_id"]
    assert api.post(f"/remediation/{rid}/reject", who="human-admin", json={"reason": "not now"}).status_code == 200
    api2 = build_api()
    _, view2 = api2.hero_plan()
    rid2 = view2["plan"]["remediation_id"]
    assert api2.post(f"/remediation/{rid2}/cancel", who="human-admin", json={"reason": "later"}).status_code == 200
    api3 = build_api()
    api3.hero_plan()
    assert api3.post("/admin/healing/halt", who="human-admin", json={"reason": "freeze"}).status_code == 200


# ---------------------------------------------------------------- approver lists


def test_I25_an_admin_without_approver_cannot_add_themselves():
    api = build_api()
    api.register()
    refused = register(api, approver_ids=["alice", "human-admin"])
    assert refused.status_code == 422 and "human-admin" in refused.text
    assert events(api, "pipeline:sales_etl", E.APPROVERS_CHANGED)[-1].payload["added"] != ["human-admin"]


def test_I25_an_admin_with_approver_adds_themselves_audited_with_one_notice():
    api = build_api()
    api.register()
    principal(api, "boss", Role.ADMIN, Role.APPROVER)
    sent_before = len(api.console.sent)
    assert register(api, who="boss", approver_ids=["alice", "human-approver", "boss"]).status_code == 201
    changed = events(api, "pipeline:sales_etl", E.APPROVERS_CHANGED)[-1].payload
    assert changed["by"] == "boss" and changed["added"] == ["boss"] and changed["removed"] == []
    assert changed["self_added"] is True
    notices = list(api.console.sent)[sent_before:]
    assert [n.kind.value for n in notices] == ["APPROVER_SELF_ADDED"]
    assert set(notices[0].fields) == {"who", "pipeline", "when"} and notices[0].fields["who"] == "boss"
    text = notices[0].text()
    assert "/approve" not in text and "\n\n" not in text


def test_I25_every_approver_change_is_audited_and_others_send_no_notice():
    api = build_api()
    api.register()
    sent_before = len(api.console.sent)
    principal(api, "dana", Role.APPROVER)
    assert register(api, approver_ids=["alice", "dana"]).status_code == 201
    changed = events(api, "pipeline:sales_etl", E.APPROVERS_CHANGED)[-1].payload
    assert changed["added"] == ["dana"] and changed["removed"] == ["human-approver"]
    assert changed["self_added"] is False and changed["by"] == "human-admin"
    assert list(api.console.sent)[sent_before:] == []


def test_I25_an_approver_added_after_the_diagnosis_cannot_approve_and_is_told_why():
    api = build_api()
    incident_id, view = api.hero_plan()
    principal(api, "late", Role.APPROVER)
    assert register(api, approver_ids=["alice", "human-approver", "late"]).status_code == 201
    rid = view["plan"]["remediation_id"]
    refused = api.post(f"/remediation/{rid}/approve", who="late", json=api.approval_body(view))
    assert refused.status_code == 403 and ADDED_AFTER in refused.text
    solution = api.get(f"/incidents/{incident_id}/solution", who="late").json()
    assert solution["caller_may_approve"] is False and solution["approve_refusal"] == ADDED_AFTER


# ---------------------------------------------------------------- HIGH risk: distinct people


def _two_approvers(h, *, granted_by: dict[str, str], created_by: dict[str, str]):
    for name in ("ann", "ben"):
        create_principal(h.auth._store, name, PrincipalType.HUMAN, frozenset({Role.APPROVER}),
                         created_by=created_by[name], granted_by=granted_by[name])
        h.principals[name] = h.auth.lookup(name)
    reg = h.registration.model_copy(update={"approver_ids": [*h.registration.approver_ids, "ann", "ben"]})
    h.store.save_registration(reg)
    h.registration = reg


def _high_risk(**kw):
    h = build("multi_failure", run_triage=False)
    _two_approvers(h, **kw)
    from tests.healing_helpers import trigger

    h.triage = trigger(h, "multi_failure")
    assert h.plan.risk_level.value == "HIGH"
    return h


@pytest.mark.parametrize("granted_by, created_by", [
    ({"ann": "admin-1", "ben": "admin-1"}, {"ann": "admin-1", "ben": "admin-2"}),  # same grantor of APPROVER
    ({"ann": "admin-1", "ben": "ann"}, {"ann": "admin-1", "ben": "admin-1"}),        # ann gave ben APPROVER
    ({"ann": "admin-1", "ben": "admin-2"}, {"ann": "admin-1", "ben": "ann"}),        # ann created ben
])
def test_I25_two_approvals_one_person_could_arrange_do_not_count_as_two(granted_by, created_by):
    h = _high_risk(granted_by=granted_by, created_by=created_by)
    h.approve("ann", execute=False)
    out = h.approve("ben", execute=False)
    assert out.approval.complete is False and h.plan.approval_status is ApprovalStatus.PENDING
    assert h.orch.execute(h.plan.remediation_id).execution.outcome == "BLOCKED"
    never_cleared(h)


def test_I25_two_approvers_from_different_grantors_count_as_two():
    h = _high_risk(granted_by={"ann": "admin-1", "ben": "admin-2"}, created_by={"ann": "admin-1", "ben": "admin-2"})
    h.approve("ann", execute=False)
    assert h.approve("ben").approval.complete is True


def test_I25_cli_grants_are_the_operators_and_are_not_counted_against_each_other():
    h = _high_risk(granted_by={"ann": OPERATOR_CLI, "ben": OPERATOR_CLI},
                   created_by={"ann": OPERATOR_CLI, "ben": OPERATOR_CLI})
    h.approve("ann", execute=False)
    assert h.approve("ben").approval.complete is True


# ---------------------------------------------------------------- principal changes are audited


def test_I25_cli_principal_changes_are_audited_without_a_password_or_token(tmp_path, monkeypatch, capsys):
    from api import cli
    from database.repository import Database, SqlAuditStore
    from tests import store_backend

    monkeypatch.setattr(cli, "load_dotenv", lambda *a, **k: None)
    url = f"sqlite:///{(tmp_path / 'cli.db').as_posix()}"
    monkeypatch.setenv("DATABASE_URL", url)
    db = Database(url)
    store_backend.track(db)
    assert cli.main(["create-principal", "--id", "zoe", "--type", "HUMAN", "--roles", "APPROVER"]) == 0
    token = capsys.readouterr().out.rsplit(" ", 1)[-1].strip()
    assert cli.main(["set-roles", "--id", "zoe", "--roles", "APPROVER,ENGINEER"]) == 0
    monkeypatch.setattr("getpass.getpass", lambda prompt="": "a-long-example-passphrase-1")
    assert cli.main(["set-password", "--id", "zoe"]) == 0
    assert cli.main(["disable-principal", "--id", "zoe"]) == 0
    trail = [e for e in SqlAuditStore(db).all() if e.incident_id == "auth:zoe"]
    kinds = [e.event_type for e in trail]
    assert kinds == [E.PRINCIPAL_CREATED, E.PRINCIPAL_ROLES_CHANGED, E.PASSWORD_CHANGED, E.PRINCIPAL_DISABLED]
    assert all(e.payload["by"] == OPERATOR_CLI and e.payload["principal_id"] == "zoe" for e in trail)
    assert trail[1].payload["added"] == ["ENGINEER"] and trail[1].payload["removed"] == []
    text = json.dumps([e.payload for e in trail])
    assert token not in text and "a-long-example-passphrase-1" not in text


def test_I25_with_no_channel_configured_the_startup_warning_says_notices_reach_only_the_console(caplog):
    import logging

    caplog.set_level(logging.WARNING)
    build_api()
    warned = [r for r in caplog.records if r.getMessage() == "notices_console_only"]
    assert warned and "console" in warned[0].detail
