"""A-03 (Rule 7): a store or audit failure anywhere before dispatch ends in BLOCKED, never in an exception that
leaves an APPROVED plan behind, and never in a request to Airflow's clear endpoint.

Each case injects a single failure (the n-th call of one store/audit method raises) after the plan was approved,
then executes. The store recovers afterwards, so the persisted BLOCKED state can be checked.
"""

import pytest

from actions.store import StoreError
from core.models.enums import AuditEventType, ExecutionStatus
from tests.healing_helpers import build


def fail_nth(obj, method: str, n: int, *, when=None):
    """Make the n-th matching call of ``obj.method`` raise StoreError once."""
    original = getattr(obj, method)
    calls = {"n": 0}

    def wrapper(*args, **kwargs):
        if when is None or when(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == n:
                raise StoreError(f"injected failure in {method}")
        return original(*args, **kwargs)

    setattr(obj, method, wrapper)
    return calls


def audit_type(kind: AuditEventType):
    return lambda *a, **kw: kw.get("event_type") is kind


# (target, method, n, filter): every step between the approval lookup and a successful write-ahead.
FAULTS = {
    "move_to_policy_validating": ("store", "set_incident_state", 1, None),
    "kill_switch_read": ("store", "is_halted", 2, None),  # 1st read is the policy context, 2nd the revalidator's
    "move_to_revalidating": ("store", "set_incident_state", 2, None),
    "move_to_executing": ("store", "set_incident_state", 3, None),
    "execution_counters": ("store", "executions", 1, None),
    "write_ahead": ("store", "write_ahead", 1, None),
    "audit_policy_validated": ("audit", "record", 1, audit_type(AuditEventType.POLICY_VALIDATED)),
    "audit_live_state_revalidated": ("audit", "record", 1, audit_type(AuditEventType.LIVE_STATE_REVALIDATED)),
    "audit_execution_queued": ("audit", "record", 1, audit_type(AuditEventType.EXECUTION_QUEUED)),
}


@pytest.mark.parametrize("fault", sorted(FAULTS))
@pytest.mark.parametrize("sql", [False, True], ids=["memory", "sqlite"])
def test_store_or_audit_failure_before_dispatch_blocks(fault, sql):
    h = build(sql=sql)
    h.approve("alice", execute=False)
    target, method, n, when = FAULTS[fault]
    fail_nth(h.store if target == "store" else h.audit, method, n, when=when)

    out = h.orch.execute(h.plan.remediation_id)  # must not raise

    assert out.execution is not None and out.execution.outcome == "BLOCKED", out.execution
    assert h.state.mutating_requests() == [] and h.clears() == []  # not even Airflow's dry-run listing
    plan = h.plan
    assert plan.execution_status is ExecutionStatus.BLOCKED and not plan.executed
    assert h.state_of() == "BLOCKED"
    assert plan.block_reason and ("injected failure" in plan.block_reason or "could not audit" in plan.block_reason)


@pytest.mark.parametrize("sql", [False, True], ids=["memory", "sqlite"])
def test_expiry_bookkeeping_failure_still_blocks(sql):
    h = build(sql=sql)
    h.approve("alice", execute=False)
    h.clock.advance((h.settings.approval_ttl_minutes + 1) * 60)
    fail_nth(h.store, "save_plan_if_unexecuted", 1)  # recording EXPIRED fails

    out = h.orch.execute(h.plan.remediation_id)

    assert out.execution.outcome == "BLOCKED" and h.state.mutating_requests() == []
    assert h.plan.execution_status is ExecutionStatus.BLOCKED


def test_blocking_survives_an_audit_outage():
    """Even with the audit log down for good, the healing path returns BLOCKED instead of raising."""
    h = build()
    h.approve("alice", execute=False)

    def down(*args, **kwargs):
        raise StoreError("audit store down")

    h.audit.record = down
    out = h.orch.execute(h.plan.remediation_id)

    assert out.execution.outcome == "BLOCKED" and h.state.mutating_requests() == []
    assert h.plan.execution_status is ExecutionStatus.BLOCKED


def test_blocked_plan_is_never_executed_later():
    h = build()
    h.approve("alice", execute=False)
    fail_nth(h.store, "set_incident_state", 1)
    assert h.orch.execute(h.plan.remediation_id).execution.outcome == "BLOCKED"

    again = h.orch.execute(h.plan.remediation_id)  # the store works now

    assert again.execution.outcome == "REFUSED" and h.state.mutating_requests() == []
