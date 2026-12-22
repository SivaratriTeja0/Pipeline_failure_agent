"""Progress tracker (Phase 7, X5): Diagnosed -> Solution ready -> Accepted / Fix applied -> Fixing ->
Verifying -> Healthy, built deterministically from the incident state, the audit trail and the plan.

"Healthy" is shown only when verification is VERIFIED and the incident is RESOLVED by that verification:
never for INCONCLUSIVE, a DRY_RUN, an uncertain dispatch, or a manual close. Verification is state-only:
the tasks and the run reached success; that does not prove the data is correct.
"""

from collections.abc import Sequence
from datetime import datetime

from core.models.audit import AuditEvent
from core.models.enums import AuditEventType, IncidentState, VerificationStatus
from core.models.guided import Progress, ProgressOutcome, ProgressStage, StageStatus
from core.models.remediation import RemediationPlan
from core.remediation.outcome import ended_by_dry_run_only

S = IncidentState
E = AuditEventType
STATE_ONLY_CAVEAT = ("Healthy means the cleared tasks and the run reached success in Airflow (state-only "
                     "verification). It does not prove the data is correct.")

# Where every incident state sits on the tracker, and what to tell the person. (stage reached, outcome)
WAITING_FOR_SUCCESSFUL_RUN = "Waiting for a successful run"

_OUTCOMES: dict[IncidentState, tuple[str, ProgressOutcome]] = {
    S.DETECTED: ("diagnosed", ProgressOutcome(
        title="Failure received", what_happened="The failure was received and is about to be investigated.",
        what_you_can_do="Wait a moment; the diagnosis appears here.", tone="info")),
    S.INVESTIGATING: ("diagnosed", ProgressOutcome(
        title="Investigating", what_happened="The agent is reading logs and run history (read-only).",
        what_you_can_do="Wait; nothing is changed in Airflow while investigating.", tone="info")),
    S.DIAGNOSED: ("diagnosed", ProgressOutcome(
        title="Diagnosed", what_happened="A diagnosis is ready; the solution is being prepared.",
        what_you_can_do="Wait for the Solution card.", tone="info")),
    S.PLAN_PROPOSED: ("solution_ready", ProgressOutcome(
        title="Solution ready", what_happened="A retry plan was prepared from Airflow's own records.",
        what_you_can_do="Review the Solution card and the exact plan.", tone="info")),
    S.AWAITING_APPROVAL: ("solution_ready", ProgressOutcome(
        title="Waiting for your decision", what_happened="A retry plan is ready. Nothing runs without approval.",
        what_you_can_do="Click Accept & fix if you are an approver, or Request approval.", tone="info")),
    S.APPROVED: ("accepted", ProgressOutcome(
        title="Accepted", what_happened="The plan was approved by an authenticated person.",
        what_you_can_do="Wait: the agent re-checks Airflow, then clears exactly the approved tasks.", tone="info")),
    S.POLICY_VALIDATING: ("fixing", ProgressOutcome(
        title="Checking policy", what_happened="Kill switches, limits and approvals are being checked.",
        what_you_can_do="Wait.", tone="info")),
    S.REVALIDATING: ("fixing", ProgressOutcome(
        title="Re-checking Airflow", what_happened="Live state is read again to make sure nothing changed.",
        what_you_can_do="Wait.", tone="info")),
    S.EXECUTING: ("fixing", ProgressOutcome(
        title="Fixing", what_happened="Clearing exactly the approved task instances in the failed run.",
        what_you_can_do="Wait.", tone="info")),
    S.VERIFYING: ("verifying", ProgressOutcome(
        title="Verifying", what_happened="Watching the cleared tasks and the run in Airflow.",
        what_you_can_do="Wait; this ends at Healthy, or explains what went wrong.", tone="info")),
    S.EXECUTION_UNCERTAIN: ("fixing", ProgressOutcome(
        title="Outcome uncertain", what_happened="Airflow may or may not have received the clear (e.g. a timeout). "
        "It is never sent twice.", what_you_can_do="Wait while the agent reads Airflow to find out.", tone="warn")),
    S.RECONCILING: ("fixing", ProgressOutcome(
        title="Finding out what happened", what_happened="Reading Airflow to see whether the clear took effect.",
        what_you_can_do="Wait; if it cannot be determined, the incident is escalated to a person.", tone="warn")),
    S.RESOLVED: ("healthy", ProgressOutcome(
        title="Resolved", what_happened="The incident is closed.", what_you_can_do="Nothing.", tone="ok")),
    S.RE_INVESTIGATING: ("verifying", ProgressOutcome(
        title="Investigating again", what_happened="The rerun did not succeed, or a fix is being re-checked; fresh "
        "evidence is being collected (bounded number of cycles).", what_you_can_do="Wait for the new diagnosis.",
        tone="warn")),
    S.ESCALATED: ("verifying", ProgressOutcome(
        title="Needs a person", what_happened="The agent stopped and handed over (for example, recovery failed twice, "
        "or the outcome could not be verified).",
        what_you_can_do="Read the timeline and evidence, fix what is needed in Airflow yourself, then close the "
        "incident manually.", tone="bad")),
    S.BLOCKED: ("fixing", ProgressOutcome(
        title="Blocked (nothing was changed)", what_happened="A safety check failed (for example Airflow changed "
        "since approval, Airflow was unavailable, or a rerun is not provably safe). Nothing ran.",
        what_you_can_do="Read the block reason. Re-run triage once the situation is clear.", tone="bad")),
    S.REJECTED: ("accepted", ProgressOutcome(
        title="Rejected", what_happened="An approver rejected the plan. It will never run.",
        what_you_can_do="Fix the issue yourself or re-run triage later.", tone="warn")),
    S.EXPIRED: ("accepted", ProgressOutcome(
        title="Approval window expired", what_happened="No decision was made in time. The plan will never run.",
        what_you_can_do="Re-run triage to get a fresh plan if a retry is still wanted.", tone="warn")),
    S.CANCELLED: ("accepted", ProgressOutcome(
        title="Cancelled", what_happened="The plan was cancelled. It will never run.",
        what_you_can_do="Re-run triage later if needed.", tone="warn")),
    S.NO_ACTION_REQUIRED: ("solution_ready", ProgressOutcome(
        title="Nothing to fix", what_happened="Nothing is broken (for example a later attempt already succeeded, or a "
        "data-quality gate worked as designed).", what_you_can_do="Close the incident.", tone="ok")),
    S.MANUAL_FIX_REQUIRED: ("solution_ready", ProgressOutcome(
        title="Your fix is needed", what_happened="The cause needs a change only a person can make (code, data, "
        "configuration or access).", what_you_can_do="Follow the steps on the Solution card, then click "
        "I applied the fix.", tone="info")),
    S.SUPERSEDED: ("accepted", ProgressOutcome(
        title="Replaced by a newer diagnosis", what_happened="This failed run was diagnosed again, so a new incident "
        "replaced this one. Nothing from this incident's plan ran or will run.",
        what_you_can_do="Open the newer incident for this run.", tone="info")),
    S.AWAITING_FIX_CONFIRMATION: ("accepted", ProgressOutcome(
        title=WAITING_FOR_SUCCESSFUL_RUN, what_happened="You said a fix was applied. The agent is waiting for "
        "Airflow to show a newer, successful run of the failed task. Until then the fix is unproven.", what_you_can_do="Trigger a test run of this task in Airflow (this agent cannot "
        "trigger runs), or wait for the next scheduled run, then click Re-check. Nothing is re-run until a later "
        "run succeeds and you approve a rerun.", tone="info")),
    S.AWAITING_CAUSE_CLEARED: ("solution_ready", ProgressOutcome(
        title="Waiting for the cause to clear", what_happened="A retry should fix this once the cause has cleared "
        "(for example an overlapping run finishing, an upstream task succeeding, or a temporary problem passing). The "
        "agent re-checks read-only; nothing is re-run while it waits.", what_you_can_do="Nothing yet. Click Re-check "
        "to look now. If the cause clears, a rerun is proposed for approval; if it does not clear in time, the "
        "incident comes back to a person.", tone="info")),
}

_ORDER = ("diagnosed", "solution_ready", "accepted", "fixing", "verifying", "healthy")
_LABELS = {"diagnosed": "Diagnosed", "solution_ready": "Solution ready", "accepted": "Accepted / fix applied",
           "fixing": "Fixing", "verifying": "Verifying", "healthy": "Healthy"}
_STAGE_EVENTS: dict[str, tuple[AuditEventType, ...]] = {
    "diagnosed": (E.ROOT_CAUSE_DETERMINED,),
    "solution_ready": (E.SOLUTION_CARD_GENERATED,),
    "accepted": (E.APPROVAL_GRANTED, E.FIX_APPLIED_ATTESTED),
    "fixing": (E.POLICY_VALIDATED, E.LIVE_STATE_REVALIDATED, E.EXECUTION_QUEUED, E.EXECUTION_DISPATCHED),
    "verifying": (E.VERIFICATION_STARTED,),
    "healthy": (E.INCIDENT_RESOLVED,),
}
_FAILED_STATES = frozenset({S.BLOCKED, S.REJECTED, S.EXPIRED, S.CANCELLED, S.ESCALATED})
_TERMINAL = frozenset({S.RESOLVED, S.ESCALATED, S.BLOCKED, S.REJECTED, S.EXPIRED, S.CANCELLED,
                       S.NO_ACTION_REQUIRED, S.MANUAL_FIX_REQUIRED, S.SUPERSEDED})


# Block reasons that mean "healing is switched off for this", not "something is wrong". A block reason is
# "<check name>: <detail>; ..." (actions/policy), or "healing halted: <reason>" from the admin halt. Matched by the
# check name at the start of each part, never by the wording of the detail.
_HEALING_OFF_CHECKS = ("healing_enabled_global", "healing_enabled_pipeline", "not_halted",
                       "action_allowed_for_pipeline", "approvers_configured", "healing halted")


def stage_of(state: IncidentState) -> str:
    return _OUTCOMES[state][0]


def _healing_off(plan: RemediationPlan | None) -> bool:
    reason = (plan.block_reason or "") if plan is not None else ""
    parts = [p.strip() for p in reason.split(";")]
    return any(p.startswith(f"{name}:") for p in parts for name in _HEALING_OFF_CHECKS)


def _last(events: Sequence[AuditEvent], kinds: tuple[AuditEventType, ...]) -> datetime | None:
    stamps = [e.timestamp for e in events if e.event_type in kinds]
    return max(stamps) if stamps else None


def build_progress(incident_id: str, state: IncidentState, events: Sequence[AuditEvent],
                   plan: RemediationPlan | None) -> Progress:
    reached, outcome = _OUTCOMES[state]
    verified = plan is not None and plan.verification_status is VerificationStatus.VERIFIED
    resolved_by_verification = state is S.RESOLVED and verified and plan is not None and plan.executed
    healthy = resolved_by_verification and any(e.event_type is E.INCIDENT_RESOLVED for e in events)
    # Shown as a finished dry run only when that was the sole reason the incident ended (structured data only).
    dry_run = ended_by_dry_run_only(state, events, [plan] if plan is not None else [])

    if state is S.RESOLVED and not healthy:
        reached = "verifying"
        outcome = ProgressOutcome(
            title="Closed manually" if any(e.event_type is E.MANUAL_CLOSE for e in events) else "Resolved",
            what_happened="The incident was closed without a verified automatic recovery.",
            what_you_can_do="Nothing, unless the pipeline fails again.", tone="ok")
    healing_off = state is S.BLOCKED and _healing_off(plan)
    if dry_run and state is S.RESOLVED:
        outcome = ProgressOutcome(
            title="Dry run: nothing sent (closed by a person)",
            what_happened="HEALING_EXECUTION_MODE was DRY_RUN, so the agent only recorded which task instances it "
            "would have cleared; nothing was sent to Airflow. A person then closed the incident by hand. No "
            "automatic fix ran and nothing was verified.",
            what_you_can_do="Nothing, unless the pipeline fails again.", tone="info")
    elif dry_run:
        outcome = ProgressOutcome(
            title="Dry run complete: nothing was changed",
            what_happened="HEALING_EXECUTION_MODE is DRY_RUN, so the agent only recorded which task instances it "
            "would have cleared (see the Remediation tab). Nothing was sent to Airflow. The incident is marked "
            "ESCALATED only because a person takes it from here; nothing failed.",
            what_you_can_do="Re-run the tasks yourself in Airflow, or ask an admin to enable LIVE mode for this "
            "environment.", tone="info")
    elif healing_off:
        outcome = ProgressOutcome(
            title="Healing is turned off: nothing was changed",
            what_happened="The plan was approved, but automatic healing is switched off, so the agent stopped before "
            f"contacting Airflow. Reason: {plan.block_reason}.",
            what_you_can_do="Re-run the failed tasks yourself in Airflow, or ask an admin to turn healing on "
            "(HEALING_ENABLED, this pipeline's healing switch, its allowed actions and its approvers) and re-run "
            "triage.",
            tone="warn")
    elif state is S.BLOCKED and plan is not None and plan.block_reason:
        outcome = outcome.model_copy(update={"what_happened": f"{outcome.what_happened} Reason: {plan.block_reason}."})
    if state is S.EXECUTION_UNCERTAIN or (plan is not None and plan.execution_status.value == "UNCERTAIN"):
        healthy = False

    reached_index = _ORDER.index(reached)
    failed = state in _FAILED_STATES and not dry_run
    stages: list[ProgressStage] = []
    for index, key in enumerate(_ORDER):
        at = _last(events, _STAGE_EVENTS[key])
        if key == "healthy":
            status = StageStatus.DONE if healthy else (StageStatus.FAILED if failed and index == reached_index + 1
                                                       else StageStatus.PENDING)
            at = at if healthy else None
        elif index < reached_index:
            status = StageStatus.DONE if at is not None or index == 0 else StageStatus.SKIPPED
        elif index == reached_index:
            status = StageStatus.FAILED if failed else (StageStatus.DONE if state in _TERMINAL else StageStatus.CURRENT)
        else:
            status = StageStatus.PENDING
        detail = ""
        if key == "accepted" and any(e.event_type is E.FIX_APPLIED_ATTESTED for e in events):
            detail = "fix applied by an engineer (attestation)"
            if state is S.AWAITING_FIX_CONFIRMATION:
                detail += "; waiting for a successful run"
        label = _LABELS[key]
        # Never leave "Fixing" on screen when no fix ran: say what actually happened instead.
        if dry_run and key == "fixing":
            label, status, detail = "Dry run", StageStatus.DONE, "recorded what it would clear; nothing sent"
        elif dry_run and key in ("verifying", "healthy"):
            status, at, detail = StageStatus.SKIPPED, None, "not applicable in DRY_RUN"
        elif healing_off and key == "fixing":
            label, status, detail = "Not fixed: healing off", StageStatus.SKIPPED, "nothing sent to Airflow"
        elif state is S.BLOCKED and key == "fixing":
            label, detail = "Not fixed: blocked", "nothing sent to Airflow"
        stages.append(ProgressStage(key=key, label=label, status=status, at=at, detail=detail))
    if healthy:
        outcome = ProgressOutcome(title="Healthy", what_happened="The approved tasks were cleared, ran again and "
                                  "succeeded; the run succeeded.", what_you_can_do="Nothing. " + STATE_ONLY_CAVEAT,
                                  tone="ok")
    return Progress(incident_id=incident_id, incident_state=state, stages=stages, outcome=outcome, healthy=healthy,
                    active=state not in _TERMINAL and state is not S.AWAITING_APPROVAL
                    and state is not S.AWAITING_FIX_CONFIRMATION and state is not S.AWAITING_CAUSE_CLEARED,
                    verification_caveat=STATE_ONLY_CAVEAT,
                    dry_run=dry_run, healing_off=healing_off)
