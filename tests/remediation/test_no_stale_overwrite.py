"""A-04: a stale copy of a plan never overwrites a plan that another caller (e.g. a second API process) has
queued, dispatched, blocked or revised meanwhile. Each test simulates the other caller winning at the worst
moment, on the in-memory and the SQLite store."""

import pytest

from actions.approval.service import PlanStateError
from actions.store import revalidated
from core.models.enums import ApprovalStatus, AuditEventType, ExecutionStatus
from tests.healing_helpers import build

STORES = pytest.mark.parametrize("sql", [False, True], ids=["memory", "sqlite"])


def winner_queues_first(h):
    """Patch write_ahead so another process wins the compare-and-set just before this caller's attempt."""
    original = h.store.write_ahead

    def racing(remediation_id, **kw):
        won = original(remediation_id, **{**kw, "action_execution_id": "aex-winner"})
        assert won is not None
        return original(remediation_id, **kw)  # this caller's attempt: refused

    h.store.write_ahead = racing


def approved_and_queued_elsewhere(h):
    """Approve, then let 'another process' write the plan ahead; return the now-stale approved copy."""
    h.approve("alice", execute=False)
    stale = h.plan
    approvals = [a.approval_id for a in h.store.approvals_for(stale.remediation_id)]
    from core.models.remediation import compute_plan_hash
    assert h.store.write_ahead(stale.remediation_id, expected_hash=compute_plan_hash(stale), approval_ids=approvals,
                               action_execution_id="aex-winner", idempotency_key="k" * 64,
                               now=h.clock()) is not None
    return stale


@STORES
def test_store_conditional_save_refuses_a_moved_on_plan(sql):
    h = build(sql=sql)
    stale = approved_and_queued_elsewhere(h)
    blocked = revalidated(stale, execution_status=ExecutionStatus.BLOCKED, block_reason="stale")
    assert h.store.save_plan_if_unexecuted(blocked) is False
    current = h.plan
    assert current.execution_status is ExecutionStatus.QUEUED and current.action_execution_id == "aex-winner"


@STORES
def test_store_conditional_save_refuses_another_version_and_accepts_the_open_plan(sql):
    h = build(sql=sql)
    plan = h.plan
    assert h.store.save_plan_if_unexecuted(plan, expected_version=plan.plan_version + 1) is False
    ok = revalidated(plan, block_reason="still open")
    assert h.store.save_plan_if_unexecuted(ok) is True and h.plan.block_reason == "still open"


@STORES
def test_losing_a_concurrent_double_submit_never_overwrites_the_winner(sql):
    h = build(sql=sql)
    h.approve("alice", execute=False)
    winner_queues_first(h)

    out = h.orch.execute(h.plan.remediation_id)

    assert out.execution.outcome == "REFUSED"
    current = h.plan
    assert current.execution_status is ExecutionStatus.QUEUED and current.action_execution_id == "aex-winner"
    assert h.state.mutating_requests() == []  # this caller dispatched nothing
    refusal = [e for e in h.audit.events(h.incident_id) if e.event_type is AuditEventType.EXECUTION_BLOCKED]
    assert refusal and refusal[-1].payload.get("plan_left_unchanged") is True


@STORES
def test_blocking_with_a_stale_copy_leaves_the_queued_plan_alone(sql):
    h = build(sql=sql)
    stale = approved_and_queued_elsewhere(h)
    report = h.orch._executor._block(stale, "late block", AuditEventType.EXECUTION_BLOCKED)
    assert report.outcome == "BLOCKED" and "left unchanged" in report.detail
    assert h.plan.execution_status is ExecutionStatus.QUEUED and h.plan.action_execution_id == "aex-winner"


@STORES
@pytest.mark.parametrize("decision", ["approve", "reject", "cancel"])
def test_a_stale_decision_is_refused_instead_of_overwriting(sql, decision):
    h = build(sql=sql)
    stale = approved_and_queued_elsewhere(h)
    service = h.orch.approvals
    update = {"approve": {"approval_status": ApprovalStatus.APPROVED},
              "reject": {"approval_status": ApprovalStatus.REJECTED, "rejection_reason": "x"},
              "cancel": {"approval_status": ApprovalStatus.CANCELLED, "block_reason": "cancelled: x"}}[decision]
    with pytest.raises(PlanStateError):
        service._save_open(revalidated(stale, **update), decision)
    assert h.plan.execution_status is ExecutionStatus.QUEUED and h.plan.action_execution_id == "aex-winner"


@STORES
def test_halt_never_blocks_a_plan_that_started_executing_meanwhile(sql):
    h = build(sql=sql)
    stale = approved_and_queued_elsewhere(h)
    h.store.all_plans = lambda: [stale]  # the halt read the plan just before another process queued it

    blocked = h.orch.halt(h.who("root"), "maintenance")

    assert blocked == []
    assert h.plan.execution_status is ExecutionStatus.QUEUED and h.plan.action_execution_id == "aex-winner"
