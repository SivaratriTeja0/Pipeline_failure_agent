"""Pipeline settings changed after a diagnosis (SPEC Rule 6, L5, L6, L7, L11; found in the 2026-10-15 rehearsal).

An incident keeps the pipeline registration it was diagnosed under. Approval, policy and live re-validation used only
that copy, so an ADMIN turning a pipeline's healing switch off after a diagnosis did not stop the plan: a real clear was
sent. Now both the registration at diagnosis and the current one must allow the plan ("both must pass"):

- healing is on only if it is on in both; allowed actions and approvers are those listed in both;
- the riskier environment counts; a task whose policy changed counts as unknown (so rerun safety is UNKNOWN);
- a pipeline that is no longer registered counts as healing off.

Turning healing on after a diagnosis does not revive that incident's plan: diagnose again (SPEC Part N).
"""

import pytest

from actions.approval.service import ForbiddenError, PlanStateError
from core.models.enums import ActionType, RecoveryScope, RiskLevel, StateMechanism, TaskType, WriteMode
from core.models.pipeline import UNKNOWN_POLICY
from core.remediation.risk import compute_risk_level
from demo.scenarios.registrations import SALES_ETL
from tests.healing_helpers import APPROVERS, build, restarted


def _strictest(diagnosed, current):
    from core.models.pipeline import strictest_registration

    return strictest_registration(diagnosed, current)


ON = SALES_ETL.model_copy(update={"healing_enabled": True, "approver_ids": ["alice", "bob"],
                                  "allowed_actions": [ActionType.RETRY_FAILED_TASK, ActionType.RETRY_FAILED_DAG_RUN],
                                  "environment": "development"})


# ------------------------------------------------------------------ the combining rule (pure)


@pytest.mark.parametrize("at_diagnosis, now, expected", [
    (True, True, True), (True, False, False), (False, True, False), (False, False, False)])
def test_healing_is_on_only_when_on_both_at_diagnosis_and_now(at_diagnosis, now, expected):
    merged = _strictest(ON.model_copy(update={"healing_enabled": at_diagnosis}),
                        ON.model_copy(update={"healing_enabled": now}))
    assert merged.healing_enabled is expected


def test_allowed_actions_and_approvers_are_only_those_listed_both_times():
    merged = _strictest(ON, ON.model_copy(update={"allowed_actions": [ActionType.RETRY_FAILED_TASK],
                                                  "approver_ids": ["bob", "carol"]}))
    assert merged.allowed_actions == [ActionType.RETRY_FAILED_TASK]
    assert merged.approver_ids == ["bob"]  # carol was added after the diagnosis; alice was removed


@pytest.mark.parametrize("at_diagnosis, now", [("development", "production"), ("production", "development"),
                                               ("development", None)])
def test_the_riskier_environment_counts(at_diagnosis, now):
    merged = _strictest(ON.model_copy(update={"environment": at_diagnosis}),
                        ON.model_copy(update={"environment": now}))
    for scope in RecoveryScope:
        assert compute_risk_level(merged.environment, scope) is max(
            compute_risk_level(at_diagnosis, scope), compute_risk_level(now, scope),
            key=[RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH].index)


def test_a_task_whose_policy_changed_counts_as_unknown():
    load = ON.policy_for("load")
    changed = ON.model_copy(update={"task_policies": {**ON.task_policies,
                                                      "load": load.model_copy(update={"idempotent": False})}})
    merged = _strictest(ON, changed)
    assert merged.policy_for("load") == UNKNOWN_POLICY
    assert merged.policy_for("extract") == ON.policy_for("extract")  # unchanged tasks keep their policy
    assert _strictest(changed, ON).policy_for("load") == UNKNOWN_POLICY  # either direction


def test_a_pipeline_no_longer_registered_counts_as_healing_off():
    merged = _strictest(ON, None)
    assert merged.healing_enabled is False and merged.approver_ids == [] and merged.allowed_actions == []


def test_an_unchanged_registration_is_unchanged():
    assert _strictest(ON, ON) == ON


# ------------------------------------------------------------------ the healing path (FAKE AIRFLOW, LIVE)


def harness(sql: bool, **kw):
    return build(sql=sql, **kw)


def set_current(h, **update) -> None:
    """An ADMIN re-registers the pipeline after the diagnosis."""
    h.store.save_registration(h.registration.model_copy(update=update))


def never_cleared(h) -> None:
    assert h.clears() == [], [r.body for r in h.clears()]


STORES = pytest.mark.parametrize("sql", [False, True], ids=["memory", "sql"])


@STORES
def test_unchanged_settings_still_heal(sql):
    h = harness(sql)
    out = h.approve("alice")
    assert out.execution is not None and out.execution.outcome == "DISPATCHED", out.execution
    assert len(h.clears()) == 1 and h.state_of() == "RESOLVED"


@STORES
def test_pipeline_healing_turned_off_after_diagnosis_blocks_and_never_clears(sql):
    """The rehearsal finding: before the fix this sent a real clear. Now approval is refused up front (SPEC L5);
    the policy-time block is covered by the between-approval-and-execution test below."""
    h = harness(sql)
    set_current(h, healing_enabled=False)
    with pytest.raises(PlanStateError, match="healing is off for pipeline sales_etl"):
        h.approve("alice")
    assert h.store.approvals_for(h.plan.remediation_id) == []
    never_cleared(h)


@STORES
def test_pipeline_healing_turned_off_between_approval_and_execution_blocks(sql):
    h = harness(sql)
    h.approve("alice", execute=False)
    set_current(h, healing_enabled=False)
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED" and "healing_enabled_pipeline" in out.execution.detail
    never_cleared(h)


@STORES
def test_pipeline_healing_turned_on_after_diagnosis_does_not_revive_the_plan(sql):
    h = harness(sql, pipeline_healing=False)
    set_current(h, healing_enabled=True)
    with pytest.raises(PlanStateError, match="when this incident was diagnosed"):
        h.approve("alice")
    never_cleared(h)


@STORES
def test_action_no_longer_allowed_after_diagnosis_blocks(sql):
    h = harness(sql)
    set_current(h, allowed_actions=[ActionType.RETRY_FAILED_DAG_RUN])
    with pytest.raises(PlanStateError, match="RETRY_FAILED_TASK is not in this pipeline's allowed actions"):
        h.approve("alice")
    never_cleared(h)


@STORES
def test_action_no_longer_allowed_between_approval_and_execution_blocks_at_policy(sql):
    h = harness(sql)
    h.approve("alice", execute=False)
    set_current(h, allowed_actions=[ActionType.RETRY_FAILED_DAG_RUN])
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED" and "action_allowed_for_pipeline" in out.execution.detail
    never_cleared(h)


@STORES
def test_approver_removed_after_diagnosis_can_no_longer_approve(sql):
    h = harness(sql)
    set_current(h, approver_ids=[a for a in APPROVERS if a != "bob"])
    with pytest.raises(ForbiddenError):
        h.approve("bob")
    never_cleared(h)


@STORES
def test_approver_added_after_diagnosis_cannot_approve_that_incident(sql):
    h = harness(sql)
    set_current(h, approver_ids=[*APPROVERS, "carol"])
    with pytest.raises(ForbiddenError):
        h.approve("carol")
    never_cleared(h)


@STORES
def test_approver_removed_between_approval_and_execution_blocks(sql):
    h = harness(sql)
    h.approve("bob", execute=False)
    set_current(h, approver_ids=[a for a in APPROVERS if a != "bob"])
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED"
    never_cleared(h)


@STORES
def test_task_policy_changed_after_approval_blocks_at_the_live_recheck(sql):
    h = harness(sql)
    h.approve("alice", execute=False)
    load = h.registration.policy_for("load")
    set_current(h, task_policies={**h.registration.task_policies,
                                  "load": load.model_copy(update={"idempotent": False})})
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED"
    assert "REVALIDATION_BLOCKED" in h.audit_types()
    never_cleared(h)


# ------------------------------------------------------------------ (1) "policy differs" = exactly the F1 digest fields


def test_policy_differs_on_exactly_the_seven_f1_digest_fields():
    from core.safety.declaration import DIGEST_FIELDS

    assert set(DIGEST_FIELDS) == {"task_type", "write_mode", "idempotent", "state_mechanism", "concurrency_behavior",
                                  "duplicate_risk", "partial_write_risk"}
    load = ON.policy_for("load")
    other = {"task_type": TaskType.FULL_REFRESH, "write_mode": WriteMode.OVERWRITE, "idempotent": False,
             "state_mechanism": StateMechanism.WATERMARK, "concurrency_behavior": "allow_overlap",
             "duplicate_risk": "high", "partial_write_risk": "high"}
    for field_name in DIGEST_FIELDS:
        assert getattr(load, field_name) != other[field_name], field_name
        changed = ON.model_copy(update={"task_policies": {**ON.task_policies,
                                                          "load": load.model_copy(update={field_name: other[field_name]})}})
        assert _strictest(ON, changed).policy_for("load") == UNKNOWN_POLICY, field_name
    retry_only = ON.model_copy(update={"task_policies": {**ON.task_policies, "load": load.model_copy(
        update={"retry_behavior": "something else entirely"})}})
    assert _strictest(ON, retry_only) == ON  # outside the digest: not a change


# ------------------------------------------------------------------ (2) halt, global switch and mode read fresh


def _on_live_recheck(h, monkeypatch, change) -> None:
    """Run ``change`` just before the second registration read of an execution: after policy, before the live
    re-check (the executor reads once for policy, once for the live re-check)."""
    real = h.store.current_registration
    calls = {"n": 0}

    def current(pipeline_id):  # each stage reads the current registration once, then combines it (I22)
        calls["n"] += 1
        if calls["n"] == 2:
            change()
        return real(pipeline_id)

    monkeypatch.setattr(h.store, "current_registration", current)


@STORES
def test_halt_between_policy_and_live_recheck_blocks(sql, monkeypatch):
    h = harness(sql)
    h.approve("alice", execute=False)
    _on_live_recheck(h, monkeypatch, lambda: h.store.set_halted(True))
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED" and "not_halted" in out.execution.detail
    assert "POLICY_VALIDATED" in h.audit_types() and "REVALIDATION_BLOCKED" in h.audit_types()
    never_cleared(h)


@pytest.mark.parametrize("env, check", [({"HEALING_ENABLED": "false"}, "healing_enabled_global"),
                                        ({"HEALING_EXECUTION_MODE": "DRY_RUN"}, "execution_mode_matches")])
def test_global_switch_and_mode_are_the_running_configuration_not_the_diagnosis(env, check):
    """Settings are fixed per process (frozen) and loaded at startup; a plan approved before a restart with healing
    off or another mode is checked against the running configuration."""
    h = harness(False)
    h.approve("alice", execute=False)
    out = restarted(h, **env).execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED" and check in out.execution.detail
    never_cleared(h)


def test_a_declaration_does_not_survive_a_changed_task_policy_at_the_live_recheck():
    """F1 + I22: the declaration is checked against the strictest policy; a digest change counts as unknown."""
    from tests.remediation.test_idempotency_declaration import declared_harness

    h = declared_harness()
    assert h.plan.remediation_class.value == "AUTOMATABLE"
    h.approve("bob", execute=False)
    load = h.registration.policy_for("load")
    set_current(h, task_policies={**h.registration.task_policies,
                                  "load": load.model_copy(update={"duplicate_risk": "high"})})
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED"
    never_cleared(h)


def test_a_declaration_made_after_the_diagnosis_does_not_make_that_plan_executable():
    from tests.remediation.test_idempotency_declaration import declared_harness

    h = declared_harness(declare=False)
    # write state unknown and no declaration: R8 UNKNOWN, so no executable plan exists
    assert h.triage.report.remediation_class.value == "BLOCKED" and h.triage.plan is None
    h.orch.declare_idempotency("sales_etl", "load", h.registration, h.who("alice"),
                               same_final_state=True, no_external_side_effects=True)
    assert [p for p in h.store.all_plans() if p.incident_id == h.incident_id] == []  # nothing appears to approve
    never_cleared(h)


# ------------------------------------------------------------------ (3) a riskier environment after the diagnosis


@STORES
def test_environment_made_riskier_after_diagnosis_is_refused_at_approval_and_records_nothing(sql):
    """Behind the registration hook (which would have voided the plan): approval is refused up front, never
    collected for a plan policy would block."""
    from actions.approval.service import PlanStateError

    h = harness(sql, registration=SALES_ETL.model_copy(update={"environment": "development"}))
    assert h.plan.risk_level is RiskLevel.LOW
    set_current(h, environment="production")
    with pytest.raises(PlanStateError, match="MEDIUM risk, above its LOW"):
        h.approve("alice")
    assert h.store.approvals_for(h.plan.remediation_id) == []
    never_cleared(h)


@STORES
def test_environment_made_riskier_after_approval_blocks_at_policy(sql):
    h = harness(sql, registration=SALES_ETL.model_copy(update={"environment": "development"}))
    h.approve("alice", execute=False)
    set_current(h, environment="production")
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED" and "risk_not_raised" in out.execution.detail
    assert "POLICY_BLOCKED" in h.audit_types()
    never_cleared(h)


def test_environment_made_riskier_between_policy_and_live_recheck_blocks(monkeypatch):
    h = harness(False, registration=SALES_ETL.model_copy(update={"environment": "development"}))
    h.approve("alice", execute=False)
    _on_live_recheck(h, monkeypatch, lambda: set_current(h, environment="production"))
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED" and "risk_not_raised" in out.execution.detail
    assert "REVALIDATION_BLOCKED" in h.audit_types()
    never_cleared(h)


@STORES
def test_high_risk_whole_run_plan_is_never_offered_for_approval(sql):
    """FAILED_DAG_RUN made HIGH by a production environment after the diagnosis (behind the hook): the first approver
    is refused with the reason; nobody is asked for a second approval on a plan policy would block."""
    from actions.approval.service import PlanStateError
    from demo.scenarios.registrations import ORDERS_ETL

    h = harness(sql, scenario="multi_failure", registration=ORDERS_ETL.model_copy(update={"environment": "dev"}))
    assert h.plan.recovery_scope is RecoveryScope.FAILED_DAG_RUN and h.plan.risk_level is RiskLevel.MEDIUM
    set_current(h, environment="production")  # FAILED_DAG_RUN in production is HIGH
    for approver in ("alice", "bob"):
        with pytest.raises(PlanStateError, match="HIGH risk, above its MEDIUM"):
            h.approve(approver)
    assert h.store.approvals_for(h.plan.remediation_id) == []
    never_cleared(h)


def test_high_risk_whole_run_plan_is_voided_at_registration_save_and_never_listed_for_approval():
    from tests.api_helpers import build_api

    api = build_api(live=True, scenario="multi_failure")
    assert api.register("orders_etl", environment="dev").status_code == 201
    incident_id = api.triage("multi_failure").json()["incident_id"]
    plan = api.plan(incident_id)["plan"]
    assert plan["recovery_scope"] == "FAILED_DAG_RUN" and plan["risk_level"] == "MEDIUM"
    assert [p["plan"]["remediation_id"] for p in api.get("/approvals/pending").json()] == [plan["remediation_id"]]
    assert api.register("orders_etl", environment="production").status_code == 201
    voided = api.plan(incident_id)
    assert voided["plan"]["execution_status"] == "BLOCKED" and voided["approval_blocked_by"] == []
    assert "environment changed" in voided["plan"]["block_reason"]
    assert api.get("/approvals/pending").json() == []
    assert api.container.store.get_incident(incident_id).state.value == "BLOCKED"
    r = api.post(f"/remediation/{plan['remediation_id']}/approve", json=api.approval_body(voided))
    assert r.status_code == 409 and api.container.store.approvals_for(plan["remediation_id"]) == []
    assert api.state.clears() == []


def test_the_remediation_view_lists_why_a_pending_plan_would_block():
    """Behind the hook: the approval page receives the reasons, so it never asks for approvers (Decision 5)."""
    from tests.api_helpers import build_api

    api = build_api(live=True, scenario="multi_failure")
    assert api.register("orders_etl", environment="dev").status_code == 201
    incident_id = api.triage("multi_failure").json()["incident_id"]
    reg = api.container.repo.get_pipeline("orders_etl")
    api.container.repo.save_pipeline(reg.model_copy(update={"environment": "production"}), "behind-the-hook")
    view = api.plan(incident_id)
    assert any("HIGH risk, above its MEDIUM" in r for r in view["approval_blocked_by"]), view["approval_blocked_by"]
    r = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", json=api.approval_body(view))
    assert r.status_code == 409 and "cannot be approved" in r.text
    assert api.state.clears() == []


# ------------------------------------------------------------------ declared upstream dependencies


def _upstream_incident():
    from tests.integration.test_declared_upstream import AFTER_FAILURE, SAME_DATE, triage, upstream_api

    api = upstream_api(declared=[{"dag_id": "orders_etl"}],
                       runs=[{"logical_date": SAME_DATE, "state": "success", "end_date": AFTER_FAILURE}])
    report, upstream = triage(api)
    assert upstream[0]["evidence_id"] in report["remediation_plan"]["cause_cleared_evidence_ids"]
    return api, report["incident_id"]


def test_upstream_dependency_undeclared_behind_the_hook_is_refused_at_approval():
    from tests.integration.test_guided_fix import accept, card_of

    api, incident_id = _upstream_incident()
    reg = api.container.repo.get_pipeline("sales_etl")
    api.container.repo.save_pipeline(reg.model_copy(update={"upstream_dependencies": {}}), "behind-the-hook")
    refused = accept(api, card_of(api, incident_id))
    assert refused.status_code == 409 and "no longer declared" in refused.text
    assert api.state.clears() == []


def test_policy_blocks_a_plan_resting_on_an_upstream_dependency_no_longer_declared():
    """The policy (and live re-check) side of the same rule, for a change after approval."""
    from core.models.pipeline import DeclaredDependency
    from tests.remediation.test_healing_units import CTX, REG, live_plan, policy_check

    dep = DeclaredDependency(dag_id="orders_etl")
    ctx = CTX.model_copy(update={"task_id": "load", "relied_declared_upstream": [dep]})
    still = REG.model_copy(update={"upstream_dependencies": {"load": [dep]}})
    assert policy_check(live_plan(), reg=still, ctx=ctx).allowed
    gone = policy_check(live_plan(), reg=REG, ctx=ctx)
    assert not gone.allowed and "declared_upstream_still_declared" in gone.block_reason


# ------------------------------------------------------------------ (4) re-registration voids stale plans; no dead end


def _register(api, **changes):
    reg = api.get("/pipelines/sales_etl").json()
    r = api.post("/pipelines/register", who="human-admin", json={**reg, **changes})
    assert r.status_code == 201, r.text


def _voided(api, incident_id):
    return [e for e in api.container.audit_store.for_incident(incident_id)
            if e.event_type.value == "PLAN_VOIDED_REGISTRATION_CHANGED"]


@pytest.mark.parametrize("change", [
    {"healing_enabled": False}, {"allowed_actions": ["RETRY_FAILED_DAG_RUN"]}, {"approver_ids": ["human-approver"]},
    {"environment": "production"}])
def test_registration_narrowed_while_awaiting_approval_voids_the_plan_audited(change):
    from tests.integration.test_guided_fix import card_of, diagnose, guided_api

    api, _ = guided_api()
    _register(api, environment="development")
    incident_id = diagnose(api)
    remediation_id = card_of(api, incident_id)["card"]["remediation_id"]
    _register(api, **change)
    plan = api.container.store.get_plan(remediation_id)
    assert plan.execution_status.value == "BLOCKED" and "changed after the diagnosis" in plan.block_reason
    assert api.container.store.get_incident(incident_id).state.value == "BLOCKED"
    [event] = _voided(api, incident_id)
    assert event.actor == "HUMAN:human-admin" and event.payload["changes"]
    assert api.state.clears() == []


def test_adding_an_approver_while_awaiting_approval_does_not_void_the_plan():
    from tests.integration.test_guided_fix import card_of, diagnose, guided_api

    api, _ = guided_api()
    incident_id = diagnose(api)
    reg = api.get("/pipelines/sales_etl").json()
    _register(api, approver_ids=[*reg["approver_ids"], "carol"])
    assert card_of(api, incident_id)["plan"] is not None and _voided(api, incident_id) == []


def test_healing_turned_on_after_diagnosis_voids_the_dead_plan_and_diagnose_again_heals():
    """The rehearsal case, end to end: no dead end. The stale plan is voided (audited), the incident is BLOCKED, and
    diagnosing again opens a new incident whose plan heals."""
    from tests.integration.test_guided_fix import accept, card_of, diagnose, guided_api

    api, cid = guided_api()
    _register(api, healing_enabled=False)
    first = diagnose(api)
    _register(api, healing_enabled=True)
    assert api.container.store.get_incident(first).state.value == "BLOCKED" and _voided(api, first)
    reasons = card_of(api, first)["healing_off_reasons"]
    assert any("when this incident was diagnosed" in r and "diagnose again" in r.lower() for r in reasons), reasons
    runs = api.get(f"/airflow-connections/{cid}/failed-runs").json()["items"]
    assert any(item["can_retriage"] for item in runs)
    second = diagnose(api)
    assert second != first and api.container.store.get_incident(first).state.value == "SUPERSEDED"
    assert accept(api, card_of(api, second)).status_code == 200
    assert len(api.state.clears()) == 1


def test_api_healing_turned_off_after_diagnosis_sends_no_clear_and_the_card_says_so():
    from tests.integration.test_guided_fix import accept, card_of, diagnose, guided_api

    api, _ = guided_api()
    incident_id = diagnose(api)
    solution = card_of(api, incident_id)
    _register(api, healing_enabled=False)
    assert any("healing is off for pipeline sales_etl" in r for r in card_of(api, incident_id)["healing_off_reasons"])
    assert accept(api, solution).status_code == 409  # the plan was voided; the stale view cannot approve it
    assert api.state.clears() == []


# ------------------------------------------------------------------ (5) unreadable registration -> BLOCKED, never UNCERTAIN


def _errors():
    from pydantic import ValidationError
    from sqlalchemy.exc import OperationalError

    from actions.store import StoreError
    from core.models.pipeline import PipelineRegistration

    try:
        PipelineRegistration.model_validate({"pipeline_id": "bad id!"})
    except ValidationError as exc:
        corrupt = exc
    return [StoreError("unknown pipeline"), OperationalError("SELECT pipelines", {}, Exception("database is locked")),
            corrupt, TimeoutError("read timed out"), RuntimeError("boom"), KeyError("data")]


@pytest.mark.parametrize("error", _errors(), ids=lambda e: type(e).__name__)
@pytest.mark.parametrize("at_call, stage", [(1, "EXECUTION_BLOCKED"), (2, "REVALIDATION_BLOCKED")],
                         ids=["policy", "live-recheck"])
def test_an_unreadable_registration_ends_blocked_before_dispatch_never_uncertain(error, at_call, stage, monkeypatch):
    h = harness(False)
    h.approve("alice", execute=False)
    calls = {"n": 0}

    def failing(pipeline_id):
        calls["n"] += 1
        if calls["n"] >= at_call:
            raise error
        return h.registration

    monkeypatch.setattr(h.store, "current_registration", failing)
    out = h.orch.execute(h.plan.remediation_id)
    plan = h.plan
    assert out.execution.outcome == "BLOCKED" and "registration unreadable" in out.execution.detail
    assert plan.execution_status.value == "BLOCKED" and plan.action_execution_id is None
    types = h.audit_types()
    assert stage in types and "EXECUTION_QUEUED" not in types and "EXECUTION_UNCERTAIN" not in types
    never_cleared(h)


def test_an_unreadable_registration_at_approval_records_nothing(monkeypatch):
    h = harness(False)

    def failing(pipeline_id):
        raise RuntimeError("registration table unavailable")

    monkeypatch.setattr(h.store, "current_registration", failing)
    with pytest.raises(RuntimeError):
        h.approve("alice")
    assert h.store.approvals_for(h.plan.remediation_id) == []
    never_cleared(h)


# ------------------------------------------------------------------ (6) no fallback to the diagnosis-time copy


def test_the_healing_boundary_never_reads_the_diagnosis_time_registration_directly():
    """In actions/, only the store's effective_registration may touch IncidentRecord.registration."""
    import ast
    from pathlib import Path

    root = Path(__file__).resolve().parents[2] / "actions"
    offenders = []
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        allowed = set()
        if path.name == "store.py":
            allowed = {n for f in ast.walk(tree) if isinstance(f, ast.FunctionDef) and f.name == "effective_registration"
                       for n in ast.walk(f)}
        offenders += [f"{path.relative_to(root.parent)}:{node.lineno}" for node in ast.walk(tree)
                      if isinstance(node, ast.Attribute) and node.attr == "registration" and node not in allowed]
    assert offenders == []
