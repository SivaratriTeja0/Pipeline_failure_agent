"""I21: the owner idempotency declaration (SPEC Part F, F1), which amends R8 only.

One named test per SPEC constraint, plus the conflict with marker evidence, the clock at expiry, and a declaration
revoked or expired between approval and execution. Integration cases run against FAKE AIRFLOW (DEMO): the hero's
[triage] marker line is removed, so the failed attempt's write state is UNKNOWN and R8 decides.
"""

from datetime import timedelta

import pytest

from core.models import ExecutionStatus
from core.models.enums import (
    ConcurrencyStatus,
    ConfidenceLevel,
    RerunSafety,
    StateMechanism,
    TargetWrite,
    TaskType,
    WriteMode,
)
from core.models.evidence import StateEvidence
from core.models.policy import TaskExecutionPolicy
from core.models.remediation import compute_plan_hash
from core.reasoning.remediation_confidence import compute_remediation_confidence
try:  # Phase 2.1b (next commit) adds the module and removes this guard and the xfail marker below
    from core.safety.declaration import (
        DECLARATION_SOURCE_RULE,
        DIGEST_FIELDS,
        IdempotencyDeclaration,
        check_declaration,
        declaration_condition,
        policy_digest,
        refusal_reason,
    )
except ImportError:
    pass
from core.safety.rerun_safety import RerunSafetyInput, evaluate_rerun_safety
from demo.scenarios.run_triage import DEMO_NOW
from tests.api_helpers import build_api
from tests.healing_helpers import build, trigger

# Committed ahead of the implementation (Phase 2.1b, next commit), which removes this marker.
pytestmark = pytest.mark.xfail(reason="Phase 2.1b not implemented yet", strict=False)

DAYS = 90
TTL = timedelta(days=DAYS)
ELIGIBLE = TaskExecutionPolicy(task_type=TaskType.UPSERT, write_mode=WriteMode.MERGE, idempotent=True,
                               state_mechanism=StateMechanism.NONE, concurrency_behavior="forbid_overlap")


def declaration(policy=ELIGIBLE, *, at=DEMO_NOW, by="alice", **update):
    return IdempotencyDeclaration(pipeline_id="sales_etl", task_id="load", declared_by=by, declared_at=at,
                                  policy_digest=policy_digest(policy), same_final_state=True,
                                  no_external_side_effects=True).model_copy(update=update)


def valid_check(policy=ELIGIBLE):
    check = check_declaration(declaration(policy), ELIGIBLE, now=DEMO_NOW + timedelta(hours=1), ttl_days=DAYS)
    assert check.valid, check.reason
    return check


def no_marker(state) -> None:
    """The failed attempt's log says nothing about its write: the target write is UNKNOWN (R8)."""
    for log in state.logs:
        log["content"] = "\n".join(ln for ln in log["content"].splitlines() if "[triage]" not in ln) + "\n"


def marker(target_write: str, stage: str):
    def mutate(state) -> None:
        for log in state.logs:
            lines = [ln for ln in log["content"].splitlines() if "[triage]" not in ln]
            lines.insert(1, f"[2026-10-09T00:02:41+00:00] {{logging_mixin.py:190}} INFO - [triage] "
                            f"target_write={target_write} failure_stage={stage}")
            log["content"] = "\n".join(lines) + "\n"
    return mutate


def declared_harness(*, mutate=no_marker, declare=True, who="alice"):
    h = build(run_triage=False, mutate=mutate)
    if declare:
        h.orch.declare_idempotency("sales_etl", "load", h.registration, h.who(who),
                                   same_final_state=True, no_external_side_effects=True)
    h.triage = trigger(h, "hero_transient_network")
    return h


def never_cleared(h) -> None:
    assert h.clears() == [], [r.body for r in h.clears()]


# ------------------------------------------------------------------ (1) what counts as a declaration


@pytest.mark.parametrize("body", [
    {"same_final_state": "dont_know", "no_external_side_effects": True},
    {"same_final_state": True, "no_external_side_effects": "dont_know"},
    {"same_final_state": False, "no_external_side_effects": True},
    {"same_final_state": True},
    {},
])
def test_I21_dont_know_or_a_missing_yes_is_not_a_declaration(body):
    api = build_api()
    assert api.register().status_code == 201
    r = api.post("/pipelines/sales_etl/tasks/load/idempotency-declaration", who="human-engineer", json=body)
    assert r.status_code == 422, r.text
    assert api.container.store.get_declaration("sales_etl", "load") is None
    with pytest.raises(ValueError):  # pydantic's ValidationError is a ValueError
        IdempotencyDeclaration(pipeline_id="sales_etl", task_id="load", declared_by="x", declared_at=DEMO_NOW,
                               policy_digest="d", same_final_state=body.get("same_final_state", False),
                               no_external_side_effects=body.get("no_external_side_effects", False))


# ------------------------------------------------------------------ (2) which tasks can be declared


@pytest.mark.parametrize("task_type, write_mode", [
    (TaskType.OVERWRITE, WriteMode.OVERWRITE), (TaskType.UPSERT, WriteMode.UPSERT),
    (TaskType.UPSERT, WriteMode.MERGE), (TaskType.FULL_REFRESH, WriteMode.OVERWRITE),
    (TaskType.SNAPSHOT, WriteMode.OVERWRITE),
])
def test_I21_overwrite_upsert_full_refresh_and_snapshot_can_be_declared(task_type, write_mode):
    policy = ELIGIBLE.model_copy(update={"task_type": task_type, "write_mode": write_mode})
    assert refusal_reason(policy) is None


@pytest.mark.parametrize("update, why", [
    ({"task_type": TaskType.APPEND, "write_mode": WriteMode.APPEND}, "append"),
    ({"task_type": TaskType.STREAMING}, "streaming"),
    ({"task_type": TaskType.INCREMENTAL_MERGE}, "incremental_merge"),
    ({"task_type": TaskType.VALIDATION_ONLY}, "validation_only"),
    ({"write_mode": WriteMode.APPEND}, "append"),
    ({"write_mode": WriteMode.UNKNOWN}, "unknown"),
    ({"state_mechanism": StateMechanism.WATERMARK}, "state mechanism"),
    ({"state_mechanism": StateMechanism.UNKNOWN}, "state mechanism"),
    ({"idempotent": None}, "idempotent"),
    ({"idempotent": False}, "idempotent"),
])
def test_I21_only_eligible_task_types_with_no_state_mechanism_and_idempotent_true_can_be_declared(update, why):
    policy = ELIGIBLE.model_copy(update=update)
    reason = refusal_reason(policy)
    assert reason is not None and why in reason
    # the same rule holds when an existing declaration is used: the task no longer qualifies, so it counts as absent
    check = check_declaration(declaration(), policy, now=DEMO_NOW + timedelta(hours=1), ttl_days=DAYS)
    assert not check.valid


def test_I21_an_ineligible_task_is_refused_at_the_api():
    api = build_api()
    assert api.register().status_code == 201
    reg = api.get("/pipelines/sales_etl").json()
    reg.pop("idempotency_declarations", None)
    reg["task_policies"]["load"].update(task_type="append", write_mode="append")
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    r = api.post("/pipelines/sales_etl/tasks/load/idempotency-declaration", who="human-engineer",
                 json={"same_final_state": True, "no_external_side_effects": True})
    assert r.status_code == 422 and "append" in r.text
    assert api.container.store.get_declaration("sales_etl", "load") is None


# ------------------------------------------------------------------ (3) it fills in only R8's UNKNOWN


def test_I21_with_a_valid_declaration_an_unknown_write_is_safe_with_conditions_never_safe():
    result = evaluate_rerun_safety(RerunSafetyInput(policy=ELIGIBLE, target_write=TargetWrite.UNKNOWN,
                                                    concurrency=ConcurrencyStatus.NONE_CONFIRMED,
                                                    declaration=valid_check()))
    assert result.outcome is RerunSafety.SAFE_WITH_CONDITIONS and result.declaration_used
    r8 = next(t for t in result.rule_trace if t.rule == "R8")
    assert r8.matched and r8.outcome is RerunSafety.SAFE_WITH_CONDITIONS and "declaration" in r8.detail
    assert [c.source_rule for c in result.conditions] == [DECLARATION_SOURCE_RULE]
    without = evaluate_rerun_safety(RerunSafetyInput(policy=ELIGIBLE, target_write=TargetWrite.UNKNOWN,
                                                     concurrency=ConcurrencyStatus.NONE_CONFIRMED))
    assert without.outcome is RerunSafety.UNKNOWN and not without.declaration_used


@pytest.mark.parametrize("policy_update, target_write, concurrency, state, rule, outcome", [
    ({"idempotent": None}, TargetWrite.COMMITTED, ConcurrencyStatus.NONE_CONFIRMED, None, "R1", RerunSafety.UNSAFE),
    ({"idempotent": False}, TargetWrite.PARTIAL_CONFIRMED, ConcurrencyStatus.NONE_CONFIRMED, None, "R3",
     RerunSafety.UNSAFE),
    ({"idempotent": False}, TargetWrite.PARTIAL_POSSIBLE, ConcurrencyStatus.NONE_CONFIRMED, None, "R5",
     RerunSafety.UNSAFE),
    ({"idempotent": False}, TargetWrite.UNKNOWN, ConcurrencyStatus.OVERLAP_CONFIRMED, None, "R6", RerunSafety.UNSAFE),
    ({"state_mechanism": StateMechanism.WATERMARK}, TargetWrite.UNKNOWN, ConcurrencyStatus.NONE_CONFIRMED,
     "unavailable", "R9", RerunSafety.UNKNOWN),
    ({"state_mechanism": StateMechanism.UNKNOWN}, TargetWrite.UNKNOWN, ConcurrencyStatus.NONE_CONFIRMED, None,
     "R10", RerunSafety.UNKNOWN),
])
def test_I21_a_declaration_never_lifts_r1_r3_r5_r6_unsafe_or_r9_r10_unknown(policy_update, target_write, concurrency,
                                                                            state, rule, outcome):
    """The engine is handed a declaration marked valid even for these policies, to prove the engine itself never
    uses it beyond R8 (in practice such policies cannot carry a valid declaration at all)."""
    policy = ELIGIBLE.model_copy(update=policy_update)
    evidence = None if state is None else StateEvidence(mechanism=policy.state_mechanism, status="UNAVAILABLE",
                                                         source="test", execution_id="run", reliability="LOW")
    inp = dict(policy=policy, target_write=target_write, concurrency=concurrency, state=evidence)
    with_decl = evaluate_rerun_safety(RerunSafetyInput(**inp, declaration=valid_check()))
    without = evaluate_rerun_safety(RerunSafetyInput(**inp))
    assert with_decl.outcome is outcome is without.outcome
    assert any(t.rule == rule and t.matched and t.outcome is outcome for t in with_decl.rule_trace)


# ------------------------------------------------------------------ (4) deterministic condition, hashed, changes void


def test_I21_the_condition_is_deterministic_names_the_declarer_and_dates_and_is_in_the_plan_hash():
    a = declaration_condition(declaration(), ttl_days=DAYS)
    assert a == declaration_condition(declaration(), ttl_days=DAYS)
    assert "alice" in a.text and "2026-10-09" in a.text and "2027-01-07" in a.text and "load" in a.text
    assert a.source_rule == DECLARATION_SOURCE_RULE
    assert declaration_condition(declaration(by="erin"), ttl_days=DAYS).text != a.text
    h = declared_harness()
    plan = h.plan
    assert plan.rerun_safety is RerunSafety.SAFE_WITH_CONDITIONS
    cond = next(c for c in plan.conditions if c.source_rule == DECLARATION_SOURCE_RULE)
    assert "alice" in cond.text
    edited = plan.model_copy(update={"conditions": [c if c is not cond else cond.model_copy(update={"text": "x"})
                                                    for c in plan.conditions]})
    assert compute_plan_hash(edited) != compute_plan_hash(plan)


@pytest.mark.parametrize("change", ["reconfirm", "revoke", "redeclare", "policy"])
def test_I21_a_changed_declaration_or_policy_blocks_existing_unexecuted_plans(change):
    h = declared_harness()
    h.approve("bob", execute=False)
    pid = h.plan.remediation_id
    h.clock.advance(60)
    if change == "reconfirm":
        h.orch.reconfirm_idempotency("sales_etl", "load", h.registration, h.who("erin"))
    elif change == "revoke":
        h.orch.revoke_idempotency("sales_etl", "load", h.who("erin"), reason="the task now appends")
    elif change == "redeclare":
        h.orch.declare_idempotency("sales_etl", "load", h.registration, h.who("root"),
                                   same_final_state=True, no_external_side_effects=True)
    else:
        changed = h.registration.model_copy(deep=True)
        changed.task_policies["load"] = changed.task_policies["load"].model_copy(update={"duplicate_risk": "high"})
        assert h.orch.registration_changed(h.registration, changed, h.who("root")) == [pid]
    plan = h.store.get_plan(pid)
    assert plan.execution_status is ExecutionStatus.BLOCKED and "idempotency declaration changed" in plan.block_reason
    assert h.orch.execute(pid).execution.outcome in ("BLOCKED", "REFUSED")
    never_cleared(h)


def test_I21_the_digest_covers_exactly_the_safety_relevant_fields():
    assert DIGEST_FIELDS == ("task_type", "write_mode", "idempotent", "state_mechanism", "concurrency_behavior",
                             "duplicate_risk", "partial_write_risk")
    assert policy_digest(ELIGIBLE.model_copy(update={"retry_behavior": "clear_and_rerun"})) == policy_digest(ELIGIBLE)
    for field_name, value in [("concurrency_behavior", "allow_overlap"), ("duplicate_risk", "high"),
                              ("partial_write_risk", "high"), ("write_mode", WriteMode.UPSERT)]:
        assert policy_digest(ELIGIBLE.model_copy(update={field_name: value})) != policy_digest(ELIGIBLE), field_name
    changed = ELIGIBLE.model_copy(update={"partial_write_risk": "high"})
    check = check_declaration(declaration(), changed, now=DEMO_NOW + timedelta(hours=1), ttl_days=DAYS)
    assert not check.valid and "changed" in check.reason


# ------------------------------------------------------------------ (5) expiry, with an injected clock


@pytest.mark.parametrize("offset, valid", [(-1, True), (0, False), (1, False)])
def test_I21_a_declaration_is_valid_one_second_before_expiry_and_unknown_at_and_after_it(offset, valid):
    now = DEMO_NOW + TTL + timedelta(seconds=offset)
    check = check_declaration(declaration(), ELIGIBLE, now=now, ttl_days=DAYS)
    assert check.valid is valid
    if not valid:
        assert "expired" in check.reason
    result = evaluate_rerun_safety(RerunSafetyInput(policy=ELIGIBLE, target_write=TargetWrite.UNKNOWN,
                                                    concurrency=ConcurrencyStatus.NONE_CONFIRMED, declaration=check))
    assert result.outcome is (RerunSafety.SAFE_WITH_CONDITIONS if valid else RerunSafety.UNKNOWN)


@pytest.mark.parametrize("offset, outcome", [(-1, "SUCCESS"), (0, "BLOCKED"), (1, "BLOCKED")])
def test_I21_expiry_is_checked_again_at_live_revalidation(offset, outcome):
    h = build(run_triage=False, mutate=no_marker)
    # declared just under the TTL ago, so it is valid at triage and approval and expires 60 s later
    declared_at = h.clock() - TTL + timedelta(seconds=60)
    h.store.save_declaration(declaration(h.registration.policy_for("load"), at=declared_at))
    h.triage = trigger(h, "hero_transient_network")
    h.approve("bob", execute=False)
    h.clock.advance(60 + offset)
    out = h.orch.execute(h.plan.remediation_id)
    if outcome == "BLOCKED":
        assert out.execution.outcome == "BLOCKED" and "rerun_safety_still_permits" in out.execution.detail
        never_cleared(h)
    else:
        assert out.execution.outcome != "BLOCKED", out.execution.detail


def test_I21_a_declaration_dated_after_now_counts_as_absent():
    check = check_declaration(declaration(at=DEMO_NOW + timedelta(seconds=1)), ELIGIBLE, now=DEMO_NOW, ttl_days=DAYS)
    assert not check.valid and "after" in check.reason


def test_I21_the_demo_clock_cannot_be_used_outside_demo_mode():
    from api.container import AppContainer, DemoClock
    from core.config import Settings

    env = {"DATABASE_URL": "sqlite://", "DEMO_MODE": "false", "AUTH_PROVIDER": "token"}
    with pytest.raises(Exception, match="DEMO CLOCK"):
        AppContainer(Settings.from_env(env), env, clock=DemoClock())
    real = AppContainer(Settings.from_env(env), {**env, "AIRFLOW_API_BASE_URL": "https://airflow.example.com"})
    assert not isinstance(real.clock, DemoClock)


# ------------------------------------------------------------------ revoked or expired between approval and execution


@pytest.mark.parametrize("how", ["revoked", "expired"])
def test_I21_revoked_or_expired_between_approval_and_execution_blocks_at_the_live_recheck(how):
    """Changed behind the void hook's back (e.g. directly in the store, or by time passing): the live re-check
    recomputes rerun safety with the declaration as it is now, and blocks."""
    h = declared_harness()
    h.approve("bob", execute=False)
    current = h.store.get_declaration("sales_etl", "load")
    if how == "revoked":
        h.store.save_declaration(current.model_copy(update={"revoked_at": h.clock(), "revoked_by": "erin",
                                                            "revoke_reason": "behind the hook"}))
    else:
        h.store.save_declaration(current.model_copy(update={"declared_at": h.clock() - TTL, "reconfirmed_at": None}))
    out = h.orch.execute(h.plan.remediation_id)
    assert out.execution.outcome == "BLOCKED" and "rerun_safety_still_permits" in out.execution.detail
    assert "REVALIDATION_BLOCKED" in h.audit_types()
    never_cleared(h)


def test_I21_revoking_through_the_service_between_approval_and_execution_never_clears():
    h = declared_harness()
    h.approve("bob", execute=False)
    h.orch.revoke_idempotency("sales_etl", "load", h.who("erin"), reason="no longer repeat-safe")
    assert h.orch.execute(h.plan.remediation_id).execution.outcome in ("BLOCKED", "REFUSED")
    never_cleared(h)


# ------------------------------------------------------------------ (6) never HIGH from a declaration


def test_I21_remediation_confidence_is_never_high_when_rerun_safety_rests_on_a_declaration():
    from core.models.enums import Reliability
    from core.models.evidence import EvidenceItem, Provenance

    item = EvidenceItem(evidence_id="e1", category="RUN_HISTORY", source="s", platform="airflow", execution_id="r",
                        description="d", value={}, reliability=Reliability.HIGH, sensitivity="INTERNAL",
                        provenance=Provenance(adapter="a", capability="c", tool="t", source="s",
                                              collected_at=DEMO_NOW, investigation_cycle=1),
                        metadata={"cause_cleared_basis": "DIRECT"})
    common = dict(diagnostic_confidence=ConfidenceLevel.HIGH, cause_cleared_items=[item],
                  same_action_previously_failed=False, cause_cleared_test_capability_unavailable=False)
    assert compute_remediation_confidence(rerun_safety=RerunSafety.SAFE, **common).level is ConfidenceLevel.HIGH
    capped = compute_remediation_confidence(rerun_safety=RerunSafety.SAFE, rests_on_declaration=True, **common)
    assert capped.level is ConfidenceLevel.MEDIUM
    assert any(b.name == "declaration_capped" and not b.passed for b in capped.basis)
    h = declared_harness()
    assert h.plan.remediation_confidence is not ConfidenceLevel.HIGH


# ------------------------------------------------------------------ (7) who may declare, audited


@pytest.mark.parametrize("who, status", [
    ("human-engineer", 201), ("human-admin", 201), ("alice", 201),
    ("human-approver", 403), ("human-viewer", 403), ("service-engineer", 403), ("service-admin", 403),
])
def test_I21_only_human_engineers_or_admins_may_declare_reconfirm_or_revoke(who, status):
    api = build_api()
    assert api.register().status_code == 201
    base = "/pipelines/sales_etl/tasks/load/idempotency-declaration"
    r = api.post(base, who=who, json={"same_final_state": True, "no_external_side_effects": True,
                                      "declared_by": "mallory", "declared_at": "2020-01-01T00:00:00+00:00"})
    assert r.status_code == status, r.text
    if status != 201:
        assert api.container.store.get_declaration("sales_etl", "load") is None
        assert api.post(base, who="human-engineer", json={"same_final_state": True,
                                                          "no_external_side_effects": True}).status_code == 201
        assert api.post(base + "/reconfirm", who=who, json={}).status_code == 403
        assert api.post(base + "/revoke", who=who, json={"reason": "x"}).status_code == 403
        return
    decl = api.container.store.get_declaration("sales_etl", "load")
    assert decl.declared_by == who and decl.declared_at == api.clock()  # identity and time never from the body
    api.clock.advance(5)
    assert api.post(base + "/reconfirm", who=who, json={}).status_code == 200
    assert api.post(base + "/revoke", who=who, json={"reason": "task changed"}).status_code == 200
    events = [e for e in api.container.audit_store.for_incident("pipeline:sales_etl")]
    kinds = [e.event_type.value for e in events]
    assert kinds[-3:] == ["IDEMPOTENCY_DECLARED", "IDEMPOTENCY_RECONFIRMED", "IDEMPOTENCY_REVOKED"]
    assert all(e.actor == f"HUMAN:{who}" and e.payload["task_id"] == "load" and e.payload["policy_digest"]
               for e in events[-3:])
    view = api.get("/pipelines/sales_etl").json()["idempotency_declarations"]["load"]
    assert view["declared_by"] == who and view["valid"] is False and "revoked" in view["reason"]


def test_I21_register_cannot_set_a_declaration():
    api = build_api()
    assert api.register().status_code == 201
    reg = api.get("/pipelines/sales_etl").json()
    reg["idempotency_declarations"] = {"load": {"declared_by": "mallory", "declared_at": "2026-10-09T00:00:00+00:00",
                                                "valid": True}}
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    assert api.container.store.get_declaration("sales_etl", "load") is None


# ------------------------------------------------------------------ (8) marker evidence wins, and it is audited


@pytest.mark.parametrize("target_write, stage, expected", [
    ("partial_possible", "mid_write", RerunSafety.UNKNOWN),   # the declaration says harmless; evidence still wins
    ("committed", "post_write", RerunSafety.SAFE_WITH_CONDITIONS),
    ("none_confirmed", "pre_write", RerunSafety.SAFE),
])
def test_I21_marker_evidence_wins_over_a_declaration_and_the_ignored_declaration_is_audited(target_write, stage,
                                                                                            expected):
    with_decl = declared_harness(mutate=marker(target_write, stage))
    without = declared_harness(mutate=marker(target_write, stage), declare=False)
    assert with_decl.triage.report.rerun_safety is without.triage.report.rerun_safety is expected
    assert [t.model_dump() for t in with_decl.triage.report.rerun_safety_rule_trace if t.rule != "R8"] == \
        [t.model_dump() for t in without.triage.report.rerun_safety_rule_trace if t.rule != "R8"]
    r8 = next(t for t in with_decl.triage.report.rerun_safety_rule_trace if t.rule == "R8")
    assert not r8.matched and "declaration not used" in r8.detail
    ignored = [e for e in with_decl.audit.events(with_decl.incident_id)
               if e.event_type.value == "IDEMPOTENCY_DECLARATION_IGNORED"]
    assert len(ignored) == 1 and ignored[0].payload["task_id"] == "load"
    assert ignored[0].payload["target_write"] == target_write.upper()
    plan = with_decl.triage.plan
    assert plan is None or not any(c.source_rule == DECLARATION_SOURCE_RULE for c in plan.conditions)


# ------------------------------------------------------------------ the Pipelines page view


def test_I21_the_pipeline_view_shows_declarer_dates_and_warns_before_expiry():
    api = build_api()
    assert api.register().status_code == 201
    assert api.post("/pipelines/sales_etl/tasks/load/idempotency-declaration", who="human-engineer",
                    json={"same_final_state": True, "no_external_side_effects": True}).status_code == 201
    view = api.get("/pipelines/sales_etl").json()["idempotency_declarations"]["load"]
    assert view["declared_by"] == "human-engineer" and view["valid"] is True and view["expires_soon"] is False
    assert view["expires_at"].startswith("2027-01-07")
    api.clock.advance((DAYS - 13) * 86400)
    view = api.get("/pipelines").json()[0]["idempotency_declarations"]["load"]
    assert view["valid"] is True and view["expires_soon"] is True
    api.clock.advance(14 * 86400)
    view = api.get("/pipelines/sales_etl").json()["idempotency_declarations"]["load"]
    assert view["valid"] is False and "expired" in view["reason"]
