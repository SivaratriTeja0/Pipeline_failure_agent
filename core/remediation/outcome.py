"""Whether an incident ended only because a DRY_RUN finished: the one decision every surface uses.

A completed DRY_RUN moves the incident EXECUTING -> ESCALATED by design: nothing was dispatched, so nothing can be
verified, and a person takes it from here. Overview, the progress tracker, Reports, Failed Runs, the
similar-incidents table, notifications and the evaluation counts all call ended_by_dry_run_only, so they cannot
disagree. It is true only when the dry run is the sole reason the incident ended. Any other escalation, block,
uncertain execution, failed or inconclusive verification, re-investigation or integrity failure anywhere in the
incident makes it false. It stays true after a person closes the incident by hand (ESCALATED -> RESOLVED through
manual close), so a dry run is never shown as resolved or as a successful fix.

Decided from structured data only: the incident state, the latest plan's execution mode, status and result, and
audit event types with their from/to states. Message text is never read. Nothing here writes anything; the
incident state and the audit trail are unchanged.
"""

from collections.abc import Sequence

from core.models.audit import AuditEvent
from core.models.enums import AuditEventType, ExecutionMode, ExecutionStatus, IncidentState, VerificationStatus
from core.models.remediation import RemediationPlan

E = AuditEventType
S = IncidentState

# Event types that mean something other than a clean dry run happened in the incident.
_TROUBLE_EVENTS = frozenset({
    E.POLICY_BLOCKED, E.REVALIDATION_BLOCKED, E.EXECUTION_BLOCKED, E.EXECUTION_UNCERTAIN, E.EXECUTION_FAILED,
    E.RECONCILIATION_STARTED, E.VERIFICATION_FAILED, E.VERIFICATION_INCONCLUSIVE, E.EVIDENCE_INTEGRITY_FAILED,
})
# States whose appearance in the incident's history keeps it red.
_TROUBLE_STATES = frozenset({S.BLOCKED.value, S.EXECUTION_UNCERTAIN.value, S.RECONCILING.value,
                             S.RE_INVESTIGATING.value})


def _latest(plans: Sequence[RemediationPlan]) -> RemediationPlan | None:
    return max(plans, key=lambda p: (p.investigation_cycle, p.plan_version)) if plans else None


def _was_dry_run(plan: RemediationPlan) -> bool:
    result = plan.execution_result or {}
    return (plan.execution_mode is ExecutionMode.DRY_RUN and plan.execution_status is ExecutionStatus.NOT_EXECUTED
            and not plan.executed and plan.action_execution_id is not None
            and plan.verification_status is VerificationStatus.NOT_VERIFIED
            and result.get("mode") == ExecutionMode.DRY_RUN.value and result.get("dispatched") is False)


def ended_by_dry_run_only(state: IncidentState, events: Sequence[AuditEvent],
                          plans: Sequence[RemediationPlan]) -> bool:
    """True only if the incident is ESCALATED (or RESOLVED by a person's manual close after that), its latest plan
    was a completed DRY_RUN, that dry run's escalation is the only escalation, and nothing else went wrong in the
    incident."""
    plan = _latest(plans)
    if state not in (S.ESCALATED, S.RESOLVED) or plan is None or not _was_dry_run(plan):
        return False
    if any(e.event_type in _TROUBLE_EVENTS or e.event_type is E.INCIDENT_RESOLVED for e in events):
        return False
    changes = [(i, e.payload) for i, e in enumerate(events) if e.event_type is E.INCIDENT_STATE_CHANGED]
    if any(p.get("to") in _TROUBLE_STATES for _, p in changes):
        return False
    dry_runs = [i for i, e in enumerate(events)
                if e.event_type is E.EXECUTION_DRY_RUN and e.remediation_id == plan.remediation_id]
    escalations = [(i, e) for i, e in enumerate(events) if e.event_type is E.INCIDENT_ESCALATED]
    to_escalated = [(i, p) for i, p in changes if p.get("to") == S.ESCALATED.value]
    if len(dry_runs) != 1 or len(escalations) != 1 or len(to_escalated) != 1:
        return False
    (escalated_at, escalation), (moved_at, move) = escalations[0], to_escalated[0]
    if not (escalation.remediation_id == plan.remediation_id and move.get("from") == S.EXECUTING.value
            and dry_runs[0] < moved_at and dry_runs[0] < escalated_at):
        return False
    to_resolved = [i for i, p in changes if p.get("to") == S.RESOLVED.value]
    if state is S.ESCALATED:
        return not to_resolved
    # Closed by a person: exactly one ESCALATED -> RESOLVED, after the escalation, preceded by a MANUAL_CLOSE.
    closes = [i for i, e in enumerate(events) if e.event_type is E.MANUAL_CLOSE]
    return (len(to_resolved) == 1 and events[to_resolved[0]].payload.get("from") == S.ESCALATED.value
            and len(closes) == 1 and moved_at < closes[0] < to_resolved[0])
