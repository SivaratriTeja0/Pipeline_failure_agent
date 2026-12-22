"""Healing orchestrator: the only caller of ``actions.executor`` (spec B2).

Wires the investigation side (TriageAgent - produces data only) to the healing boundary
(approval -> policy -> live re-validation -> executor -> verification) and owns the incident loop:

  VERIFIED          -> RESOLVED
  RECOVERY_FAILED   -> re-investigate (new cycle, own 5-call budget) until MAX_HEALING_CYCLES -> ESCALATED
  INCONCLUSIVE      -> ESCALATED (never closes the incident)
  MANUAL_FIX_REQUIRED -> engineer attests the fix (POST /incidents/{id}/fix-applied) -> AWAITING_FIX_CONFIRMATION
  AWAITING_CAUSE_CLEARED (SPEC Z4.1) -> read-only re-checks (POST /incidents/{id}/recheck, or the sweeper) ->
                      cause cleared: re-investigation, whose plan needs its own approval; window over or the run
                      changed outside the agent: MANUAL_FIX_REQUIRED, and a person is notified
                      -> read-only re-check (POST /incidents/{id}/recheck); only a CONFIRMED fix leads to
                         re-investigation, which may propose a rerun plan that needs its own approval

After every triage a Solution card is built (LLM prose, deterministic facts) and audited.

Principals are passed in by the API layer after authentication; nothing here accepts an identity
from a request body. Phase 5 exposes these operations over HTTP.
"""

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Any

from pydantic import BaseModel

from actions.approval.service import (
    ApprovalOutcome,
    ApprovalService,
    ForbiddenError,
    PlanStateError,
    StaleViewError,
    UnauthenticatedError,
)
from actions.executor.executor import ExecutionReport, HealingExecutor
from actions.lifecycle import Lifecycle
from actions.policy.engine import PolicyEngine
from actions.registry import ACTION_REGISTRY
from actions.revalidation.revalidator import LiveStateRevalidator
from actions.store import HealingStore, IncidentRecord, revalidated
from actions.verification.verifier import Verifier
from actions.write_access import WriteAccess
from adapters.base.interfaces import AdapterError, PipelineAdapter, RemediationExecutor
from agent.evidence_pipeline import EvidencePipeline
from agent.llm_consent import consent_scope
from agent.llm_provider import LLMProvider
from agent.solution import write_solution
from agent.triage_agent import TriageAgent, TriageContext, TriageResult
from core.canonical import canonical_hash
from core.config import Settings
from core.evidence.conventions import CAUSE_CLEARED_CANDIDATE, FIX_ATTESTATION
from core.evidence.freshness import FreshnessContext
from core.evidence.integrity import (
    EVIDENCE_DIGESTS,
    IntegrityStatus,
    check_integrity,
    evidence_digest,
    recorded_digests,
)
from core.logging_setup import get_logger
from core.models.auth import Principal
from core.models.base import utcnow
from core.models.enums import (
    ApprovalDecision,
    ApprovalStatus,
    AuditEventType,
    EvidenceCategory,
    ExecutionStatus,
    IncidentState,
    PrincipalType,
    Reliability,
    Role,
    Sensitivity,
    VerificationStatus,
)
from core.models.events import PipelineFailureEvent
from core.models.evidence import EvidenceItem, Provenance
from core.models.guided import FixType, SolutionCard
from core.models.pipeline import (
    PipelineRegistration,
    registration_changes,
    registration_narrowed,
    registration_stale,
)
from core.models.policy import TaskExecutionPolicy
from core.models.reads import ReadRequest, ReadStatus
from core.models.report import UniversalTriageReport
from core.taxonomy.categories import FailureCategory
from core.remediation.audit import AuditLog
from core.remediation.conditions import current_conditions, describe_changes
from core.remediation.fix_confirmation import FixCheck, FixVerdict, assess_fix
from core.remediation.waiting import WaitCheck, WaitVerdict, assess_wait, waiting_text
from core.remediation.outcome import ended_by_dry_run_only
from core.remediation.selector import FAILED, action_signature
from core.safety.check_declaration import CheckTaskDeclaration, check_task_refusal, graph_refusal
from core.safety.declaration import (
    DECLARATION_CONDITION_PREFIX,
    DeclarationError,
    IdempotencyDeclaration,
    policy_digest,
    refusal_reason,
)
from core.remediation.solution_card import build_solution_card, fix_type_for, waiting_ended_card
from notifications.notifier import (
    NotificationKind,
    Notifier,
    approval_request_notification,
    outcome_notification,
    triage_notification,
)
from security.auth import AuthProvider

_MAX_NOTE = 2000
_log = get_logger(__name__)


class HealingOutcome(BaseModel):
    """What happened after an approval / execution request, end to end."""

    execution: ExecutionReport | None = None
    approval: ApprovalOutcome | None = None
    reinvestigation: TriageResult | None = None
    incident_state: IncidentState


class RecheckOutcome(BaseModel):
    """Result of a fix re-check: the deterministic verdict, and the re-investigation if it ran."""

    check: FixCheck | WaitCheck  # WaitCheck: a re-check while waiting for the cause to clear (SPEC Z4.1)
    reinvestigation: TriageResult | None = None
    incident_state: IncidentState


class HealingOrchestrator:
    def __init__(
        self,
        *,
        adapter: PipelineAdapter,
        provider: LLMProvider,
        settings: Settings,
        audit: AuditLog,
        store: HealingStore,
        auth: AuthProvider,
        backend: RemediationExecutor | None,
        clock: Callable[[], datetime] = utcnow,
        sleep: Callable[[float], None],
        notifier: Notifier | None = None,
        report_sink: Callable[[UniversalTriageReport], None] | None = None,
        card_sink: Callable[[SolutionCard], None] | None = None,
        card_source: Callable[[str], SolutionCard | None] | None = None,
        ui_base_url: str = "http://localhost:8501",
        write_access: WriteAccess | None = None,
        llm_consent: Callable[[PipelineRegistration], str | None] | None = None,
    ) -> None:
        self.settings = settings
        self._provider = provider
        self._llm_consent = llm_consent
        self._card_sink = card_sink
        self._card_source = card_source
        self.cards: dict[str, SolutionCard] = {}
        self._notifier = notifier
        self._report_sink = report_sink
        self._ui = ui_base_url
        self.audit = audit
        self.store = store
        self._adapter = adapter
        self._clock = clock
        capabilities = backend.action_capabilities() if backend is not None else frozenset()
        self.action_capabilities = capabilities
        self._agent = TriageAgent(adapter, provider, settings, audit, action_capabilities=capabilities, clock=clock,
                                  declarations=store.get_declaration,
                                  check_declarations=store.get_check_declaration)
        # SPEC B5: in LIVE, approval, policy, the live re-check and dispatch use this connection's own write access
        self.write_access = write_access
        self.approvals = ApprovalService(store, audit, settings, clock, write_access=write_access, grants=auth.grants)
        self._life = Lifecycle(store, audit)
        self._executor = None if backend is None else HealingExecutor(
            store=store, audit=audit, settings=settings,
            policy=PolicyEngine(settings, ACTION_REGISTRY, capabilities),
            revalidator=LiveStateRevalidator(adapter, auth, settings, clock, declarations=store.get_declaration),
            backend=backend, reader=adapter,
            verifier=Verifier(adapter, settings, clock=clock, sleep=sleep, check_declarations=self._declared_checks),
            clock=clock, sleep=sleep, write_access=write_access, grants=auth.grants)

    @property
    def adapter(self) -> PipelineAdapter:
        """The read-only adapter this orchestrator investigates with."""
        return self._adapter

    # ------------------------------------------------------------------ intake

    def _persist(self, result: TriageResult, event: PipelineFailureEvent, registration: PipelineRegistration,
                 previous: IncidentRecord | None, *, supersedes: str | None = None) -> TriageResult:
        report = result.report
        record = IncidentRecord(
            incident_id=report.incident_id, event=event, registration=registration, state=report.incident_state,
            investigation_cycle=report.investigation_cycles[-1].cycle if report.investigation_cycles else 1,
            category=report.failure_category, evidence=report.evidence,
            plan_ids=(previous.plan_ids if previous else []) + ([result.plan.remediation_id] if result.plan else []),
            failed_signatures=previous.failed_signatures if previous else [],
            attestations=previous.attestations if previous else [],
            supersedes=previous.supersedes if previous else supersedes,
            superseded_by=previous.superseded_by if previous else None)
        self.store.save_incident(record)
        self._record_evidence_digests(report.incident_id)
        if self._report_sink is not None:
            self._report_sink(report)
        self._solution_card(result)
        self._notify(triage_notification(report, self._ui))
        if result.plan is not None:
            self.store.save_plan(result.plan)
            self.approvals.request_approval(result.plan.remediation_id)
            self._notify(approval_request_notification(result.plan, self.approvals.required(result.plan), self._ui))
        return result

    def _solution_card(self, result: TriageResult) -> SolutionCard:
        """LLM prose (untrusted) + deterministic facts -> Solution card. Audited; never executes anything."""
        report, plan = result.report, result.plan
        draft = write_solution(self._provider, report, plan, send_code_excerpt=self.settings.send_code_excerpt_to_llm)
        manual = fix_type_for(report) is FixType.GUIDED_MANUAL
        next_run = self._adapter.next_scheduled_run(report.pipeline_id) if manual else None
        paused = manual and self._adapter.is_paused(report.pipeline_id) is True
        build = build_solution_card(report=report, plan=plan, draft=draft.draft,
                                    injection_suspected=bool(result.sanitize.injection_evidence_ids),
                                    execution_mode=self.settings.healing_execution_mode, now=self._clock(),
                                    next_run_at=next_run, paused=paused)
        card = build.card
        if build.suppressed_reason is not None:
            self.audit.record(incident_id=report.incident_id, actor="SYSTEM",
                              event_type=AuditEventType.SOLUTION_CARD_SUPPRESSED_CODE,
                              payload={"reason": build.suppressed_reason, "cycle": card.investigation_cycle})
        self.audit.record(incident_id=report.incident_id, actor="SYSTEM",
                          event_type=AuditEventType.SOLUTION_CARD_GENERATED,
                          remediation_id=card.remediation_id,
                          payload={"fix_type": card.fix_type.value, "cycle": card.investigation_cycle,
                                   "steps": len(card.steps), "llm_written": card.llm_written,
                                   "suggested_change": card.suggested_change is not None,
                                   "draft_rejected": draft.rejected_reason})
        self.cards[report.incident_id] = card
        if self._card_sink is not None:
            self._card_sink(card)
        return card

    def _notify(self, notification) -> None:
        if self._notifier is not None:
            self._notifier.send(notification)

    def _notify_outcome(self, outcome: "HealingOutcome") -> "HealingOutcome":
        report = outcome.execution
        if report is None or report.plan is None:
            return outcome
        plan = report.plan
        fields = {"plan": f"{plan.remediation_id} v{plan.plan_version}", "outcome": report.outcome,
                  "execution_status": plan.execution_status.value, "execution_mode": plan.execution_mode.value,
                  "executed": plan.executed, "detail": report.detail, "incident_state": outcome.incident_state.value}
        if plan.execution_status is ExecutionStatus.UNCERTAIN:
            self._notify(outcome_notification(NotificationKind.EXECUTION_UNCERTAIN, plan.incident_id,
                                              "Execution outcome UNCERTAIN (not resent)", fields, self._ui))
        else:
            title = f"Execution {report.outcome}"
            if report.outcome == "DRY_RUN":
                title += ": nothing was sent to Airflow; a person decides next steps"
            self._notify(outcome_notification(NotificationKind.EXECUTION_RESULT, plan.incident_id, title, fields,
                                              self._ui))
        if report.verification is not None:
            self._notify(outcome_notification(
                NotificationKind.VERIFICATION_RESULT, plan.incident_id,
                f"Verification {report.verification.status.value}",
                {**fields, "verification_depth": report.verification.depth.value}, self._ui))
        state = self._life.state(plan.incident_id)
        if state is IncidentState.ESCALATED:
            # A finished DRY_RUN alone is not an escalation worth paging for (the shared decision, structured data
            # only). Anything else that went wrong in the incident still alerts.
            plans = [self.store.get_plan(pid) for pid in self.store.get_incident(plan.incident_id).plan_ids]
            if ended_by_dry_run_only(state, self.audit.events(plan.incident_id), plans):
                _log.info("escalation_alert_suppressed", extra={"incident_id": plan.incident_id,
                                                                "remediation_id": plan.remediation_id,
                                                                "reason": "dry_run_only"})
            else:
                self._notify(outcome_notification(NotificationKind.ESCALATION, plan.incident_id,
                                                  "Incident escalated", fields, self._ui))
        return outcome

    @contextmanager
    def _llm_scope(self, registration: PipelineRegistration) -> Iterator[None]:
        """SPEC B3: every LLM request inside (the triage and its solution prose) asks for this pipeline's consent at
        that moment. Without a consent function (orchestrators built directly, e.g. in tests) no scope is opened."""
        if self._llm_consent is None:
            yield
            return
        consent = self._llm_consent
        with consent_scope(lambda: consent(registration)):
            yield

    def handle_failure(self, event: PipelineFailureEvent, registration: PipelineRegistration) -> TriageResult:
        with self._llm_scope(registration):
            return self._persist(self._agent.triage(event, registration), event, registration, None)

    # ------------------------------------------------------------------ re-triage of a failed run (SPEC Part N)

    SUPERSEDABLE = frozenset({IncidentState.BLOCKED, IncidentState.REJECTED, IncidentState.EXPIRED,
                              IncidentState.CANCELLED})

    def chain_head(self, incident_id: str) -> str:
        """Follow superseded_by links to the newest incident for this failed run."""
        seen: set[str] = set()
        current = incident_id
        while current not in seen:
            seen.add(current)
            successor = self.store.get_incident(current).superseded_by
            if successor is None:
                return current
            current = successor
        return current

    def _block_unverifiable_open_plans(self, incident: IncidentRecord) -> None:
        """A pending plan resting on cause-cleared evidence that fails its integrity check is BLOCKED (fail closed)."""
        trusted = {e.evidence_id for e in self.trusted_evidence(incident.incident_id)}
        for remediation_id in incident.plan_ids:
            plan = self.store.get_plan(remediation_id)
            if (plan.execution_status is not ExecutionStatus.NOT_EXECUTED or plan.action_execution_id is not None
                    or plan.approval_status not in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED)):
                continue
            untrusted = sorted(set(plan.cause_cleared_evidence_ids) - trusted)
            if not untrusted:
                continue
            reason = f"cause-cleared evidence {untrusted} failed its integrity check; superseded by a re-triage"
            if self.store.save_plan_if_unexecuted(revalidated(plan, execution_status=ExecutionStatus.BLOCKED,
                                                              block_reason=reason)):
                self._life.record(incident.incident_id, AuditEventType.EXECUTION_BLOCKED, {"reason": reason},
                                  remediation_id=remediation_id)
                self._life.move_if_legal(incident.incident_id, IncidentState.BLOCKED, reason=reason,
                                         remediation_id=remediation_id)

    # SPEC Part N, "Healing set up after the diagnosis": states from which a setup change allows a re-triage.
    SETUP_RETRIAGE_STATES = SUPERSEDABLE | frozenset({
        IncidentState.MANUAL_FIX_REQUIRED, IncidentState.NO_ACTION_REQUIRED, IncidentState.AWAITING_FIX_CONFIRMATION,
        IncidentState.PLAN_PROPOSED, IncidentState.AWAITING_APPROVAL, IncidentState.AWAITING_CAUSE_CLEARED})
    SETUP_CHANGED = "healing setup changed; diagnosed again"
    _WRITE_CREDENTIAL_EVENTS = frozenset({AuditEventType.AIRFLOW_CREDENTIALS_REPLACED,
                                          AuditEventType.AIRFLOW_CREDENTIALS_REMOVED})

    def _nothing_tried(self, incident_id: str) -> bool:
        """No plan of the chain was ever approved (partial approvals included) or executed (DRY_RUN included)."""
        if self.store.executions_for_chain(incident_id):
            return False
        for member in self.store.incident_chain(incident_id):
            for plan in self.store.plans_for_incident(member):
                if any(r.decision is ApprovalDecision.APPROVED for r in self.store.approvals_for(plan.remediation_id)):
                    return False
        return True

    def setup_changed_since_diagnosis(self, incident: IncidentRecord) -> bool:
        """The pipeline's healing setup differs from the one this incident was diagnosed under (SPEC Part N)."""
        diagnosed = incident.registration
        current = self.store.current_registration(diagnosed.pipeline_id)
        if current is None:
            return False  # unregistered: healing off; nothing to diagnose again for
        if (diagnosed.healing_enabled != current.healing_enabled
                or set(diagnosed.allowed_actions) != set(current.allowed_actions)
                or set(diagnosed.approver_ids) != set(current.approver_ids)
                or diagnosed.environment != current.environment or diagnosed.connection_id != current.connection_id):
            return True
        tasks = set(diagnosed.task_policies) | set(current.task_policies)
        if any(policy_digest(diagnosed.policy_for(t)) != policy_digest(current.policy_for(t)) for t in tasks):
            return True
        if current.connection_id is None:
            return False
        events = self.audit.events(incident.incident_id)
        if not events:
            return False
        diagnosed_seq = events[0].seq  # the hash chain's order: later events have a higher seq
        return any(e.event_type in self._WRITE_CREDENTIAL_EVENTS and e.payload.get("credential") == "write"
                   and e.seq > diagnosed_seq for e in self.audit.events(f"connection:{current.connection_id}"))

    def setup_retriage_allowed(self, incident_id: str) -> bool:
        incident = self.store.get_incident(incident_id)
        return (incident.state in self.SETUP_RETRIAGE_STATES and self._nothing_tried(incident_id)
                and self.setup_changed_since_diagnosis(incident))

    def retriage_check(self, incident_id: str) -> tuple[bool, str]:
        """Read-only (nothing recorded): would an explicit re-triage open a new incident, and why not."""
        incident = self.store.get_incident(incident_id)
        if self.setup_retriage_allowed(incident_id):
            return True, ""
        if incident.state not in self.SUPERSEDABLE:
            return False, ""
        if incident.investigation_cycle + 1 > self.settings.max_healing_cycles:
            return False, (f"this run has had {incident.investigation_cycle} investigation cycle(s) "
                           f"(MAX_HEALING_CYCLES={self.settings.max_healing_cycles}); it needs a person")
        return True, ""

    def _block_for_setup_change(self, incident: IncidentRecord) -> None:
        for remediation_id in incident.plan_ids:
            plan = self.store.get_plan(remediation_id)
            if (plan.execution_status is not ExecutionStatus.NOT_EXECUTED or plan.action_execution_id is not None
                    or plan.approval_status not in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED)):
                continue
            if self.store.save_plan_if_unexecuted(revalidated(plan, execution_status=ExecutionStatus.BLOCKED,
                                                              block_reason=self.SETUP_CHANGED)):
                self._life.record(incident.incident_id, AuditEventType.EXECUTION_BLOCKED,
                                  {"reason": self.SETUP_CHANGED}, remediation_id=remediation_id)
                self._life.move_if_legal(incident.incident_id, IncidentState.BLOCKED, reason=self.SETUP_CHANGED,
                                         remediation_id=remediation_id)

    def supersede(self, incident_id: str, event: PipelineFailureEvent,
                  registration: PipelineRegistration) -> TriageResult | str | None:
        """Explicit re-triage of the same failed run. Returns the new incident's result, a refusal reason (str), or
        None when the existing incident is still open and the request deduplicates to it."""
        incident = self.store.get_incident(incident_id)
        self._block_unverifiable_open_plans(incident)
        incident = self.store.get_incident(incident_id)
        if self.setup_retriage_allowed(incident_id):
            # SPEC Part N: healing was set up after this diagnosis and nothing was ever tried. Unexecuted plans are
            # BLOCKED first (fail closed); the new incident has its own budget, since no healing cycle was used.
            self._block_for_setup_change(incident)
            cycle = 1
        elif incident.state not in self.SUPERSEDABLE:
            return None
        else:
            cycle = incident.investigation_cycle + 1
        if cycle > self.settings.max_healing_cycles:
            reason = (f"re-triage refused: this failed run has had {incident.investigation_cycle} investigation "
                      f"cycle(s) (MAX_HEALING_CYCLES={self.settings.max_healing_cycles}); it needs a person")
            self._life.record(incident_id, AuditEventType.RETRIAGE_REFUSED, {"reason": reason})
            return reason
        new_id = "inc-" + canonical_hash([event.platform, event.event_id, "supersedes", incident_id])[:12]
        ctx = TriageContext(incident_id=new_id, investigation_cycle=cycle, supersedes=incident_id,
                            previously_failed_signatures=frozenset(incident.failed_signatures))
        with self._llm_scope(registration):
            result = self._persist(self._agent.triage(event, registration, ctx), event, registration, None,
                                   supersedes=incident_id)
        self._life.move(incident_id, IncidentState.SUPERSEDED, reason=f"superseded by {new_id} (re-triage)")
        self.store.save_incident(self.store.get_incident(incident_id).model_copy(update={"superseded_by": new_id}))
        self._life.record(incident_id, AuditEventType.INCIDENT_SUPERSEDED, {"superseded_by": new_id})
        self._life.record(new_id, AuditEventType.INCIDENT_SUPERSEDED, {"supersedes": incident_id, "cycle": cycle})
        return result

    # ------------------------------------------------------------------ approval API

    def approve(self, remediation_id: str, principal: Principal | None, body: Mapping[str, Any], *,
                execute: bool = True) -> HealingOutcome:
        before = self.store.get_plan(remediation_id)
        if self._regenerate_if_outdated(remediation_id):
            plan = self.store.get_plan(remediation_id)
            raise StaleViewError(
                f"The plan was regenerated with the current conditions (version {plan.plan_version}; your approval "
                f"was not recorded). {describe_changes(before.conditions, plan.conditions)} Review the new version "
                "and approve it if it is still right.")
        outcome = self.approvals.approve(remediation_id, principal, body)
        plan = outcome.plan
        if outcome.complete and execute:
            result = self.execute(remediation_id)
            return result.model_copy(update={"approval": outcome})
        return HealingOutcome(approval=outcome, incident_state=self._life.state(plan.incident_id))

    def reject(self, remediation_id: str, principal: Principal | None, reason: str,
               body: Mapping[str, Any] | None = None) -> IncidentState:
        plan = self.approvals.reject(remediation_id, principal, reason, body)
        return self._life.state(plan.incident_id)

    def cancel(self, remediation_id: str, principal: Principal | None, reason: str) -> IncidentState:
        plan = self.approvals.cancel(remediation_id, principal, reason)
        return self._life.state(plan.incident_id)

    def revise(self, remediation_id: str, principal: Principal | None, changes: Mapping[str, Any]):
        return self.approvals.revise(remediation_id, principal, changes)

    # ------------------------------------------------------------------ execution + loop

    def _regenerate_if_outdated(self, remediation_id: str) -> bool:
        """SPEC C9/L1/L10: an unexecuted plan must carry exactly the code-generated conditions its cause-cleared
        evidence requires today. If it does not (e.g. created before those conditions existed), the system revises
        it (new version, approvals void) and returns True. Evidence that fails its integrity check blocks approval."""
        plan = self.store.get_plan(remediation_id)
        if plan.execution_status is not ExecutionStatus.NOT_EXECUTED or plan.approval_status not in (
                ApprovalStatus.PENDING, ApprovalStatus.APPROVED):
            return False
        trusted = {e.evidence_id: e for e in self.trusted_evidence(plan.incident_id)}
        untrusted = sorted(set(plan.cause_cleared_evidence_ids) - set(trusted))
        if untrusted:
            raise PlanStateError(f"cannot approve: cause-cleared evidence {untrusted} failed its integrity check "
                                 "(not found, edited, or stored before digests were recorded); re-run triage")
        conditions = current_conditions(plan, [trusted[i] for i in plan.cause_cleared_evidence_ids])
        if conditions is None:
            return False
        self.approvals.regenerate_conditions(remediation_id, conditions,
                                             "code-generated conditions (SPEC L1/L10) were missing or out of date")
        return True

    def execute(self, remediation_id: str) -> HealingOutcome:
        plan = self.store.get_plan(remediation_id)
        try:
            regenerated = self._regenerate_if_outdated(remediation_id)
        except PlanStateError as exc:
            self._life.record(plan.incident_id, AuditEventType.EXECUTION_BLOCKED, {"reason": str(exc)},
                              remediation_id=remediation_id)
            return HealingOutcome(incident_state=self._life.state(plan.incident_id))
        if regenerated:  # an approval under the old conditions never leads to execution
            return HealingOutcome(incident_state=self._life.state(plan.incident_id))
        if self._executor is None:
            self._life.record(plan.incident_id, AuditEventType.EXECUTION_BLOCKED,
                              {"reason": "no remediation executor for this platform (healing NOT_APPLICABLE)"},
                              remediation_id=remediation_id)
            return HealingOutcome(incident_state=self._life.state(plan.incident_id))
        report = self._executor.execute_approved(remediation_id)
        return self._notify_outcome(self._after_execution(report))

    def _after_execution(self, report: ExecutionReport) -> HealingOutcome:
        plan = report.plan
        if plan is None:
            return HealingOutcome(execution=report, incident_state=IncidentState.BLOCKED)
        incident_id = plan.incident_id
        verification = report.verification
        if verification is None:
            return HealingOutcome(execution=report, incident_state=self._life.state(incident_id))
        listing_ok = (plan.execution_result or {}).get("listing_matches_plan") is not False
        if verification.status is VerificationStatus.VERIFIED and listing_ok:
            self._life.move(incident_id, IncidentState.RESOLVED, reason="verified: " + verification.detail,
                            remediation_id=plan.remediation_id)
            self._life.record(incident_id, AuditEventType.INCIDENT_RESOLVED,
                              {"verification_depth": verification.depth.value, "detail": verification.detail},
                              remediation_id=plan.remediation_id)
            return HealingOutcome(execution=report, incident_state=IncidentState.RESOLVED)
        if verification.status is VerificationStatus.RECOVERY_FAILED:
            return self._recovery_failed(report)
        reason = ("platform cleared a different set than approved" if not listing_ok
                  else f"verification {verification.status.value}: {verification.detail}")
        self._life.escalate(incident_id, reason, remediation_id=plan.remediation_id)
        return HealingOutcome(execution=report, incident_state=IncidentState.ESCALATED)

    def _recovery_failed(self, report: ExecutionReport) -> HealingOutcome:
        plan = report.plan
        if plan is None or plan.target is None or plan.action_type is None:
            return HealingOutcome(execution=report, incident_state=IncidentState.ESCALATED)
        incident = self.store.get_incident(plan.incident_id)
        signature = action_signature(plan.action_type, plan.target, plan.task_instances_to_clear)
        incident = incident.model_copy(update={"failed_signatures": [*incident.failed_signatures, signature]})
        self.store.save_incident(incident)
        cycles = self.store.executions_for_chain(plan.incident_id)  # per incident chain (SPEC L6)
        if cycles >= self.settings.max_healing_cycles:
            self._life.escalate(plan.incident_id, f"recovery failed after {cycles} healing cycle(s) "
                                f"(MAX_HEALING_CYCLES={self.settings.max_healing_cycles})",
                                remediation_id=plan.remediation_id)
            return HealingOutcome(execution=report, incident_state=IncidentState.ESCALATED)

        self._life.move(plan.incident_id, IncidentState.RE_INVESTIGATING, reason="recovery failed; new cycle",
                        remediation_id=plan.remediation_id)
        event = self._event_after_failure(incident, plan.task_instances_to_clear)
        if event is None:
            self._life.escalate(plan.incident_id, "run state unreadable after the failed recovery")
            return HealingOutcome(execution=report, incident_state=IncidentState.ESCALATED)
        result = self._reinvestigate(incident, event, attestations=[])
        return HealingOutcome(execution=report, reinvestigation=result,
                              incident_state=self._life.state(plan.incident_id))

    def _event_after_failure(self, incident: IncidentRecord, refs: list) -> PipelineFailureEvent | None:
        """The new failure of the primary task becomes the event for the next cycle."""
        event = incident.event
        try:
            snapshot = self._adapter.get_run_snapshot(event.pipeline_id, event.execution_id)
        except AdapterError:
            return None
        if snapshot is None:
            return None
        primary = event.task_id or next((r.task_id for r in refs if r.observed_state == FAILED), None)
        ti = next((t for t in snapshot.task_instances if t.task_id == primary and t.state == FAILED), None)
        if ti is None:
            return None
        return event.model_copy(update={
            "attempt_number": ti.try_number, "failure_time": ti.end_date, "end_time": ti.end_date,
            "metadata": {**event.metadata, "try_number": ti.try_number}})

    # ------------------------------------------------------------------ stored-evidence integrity (SPEC L1)

    def _record_evidence_digests(self, incident_id: str) -> None:
        """Record, in the hash-chained audit log, a digest of each stored evidence item not yet recorded."""
        stored = self.store.get_incident(incident_id).evidence
        known = recorded_digests(self.audit.events(incident_id))
        new = {e.evidence_id: evidence_digest(e) for e in stored if e.evidence_id not in known}
        if new:
            self._life.record(incident_id, AuditEventType.EVIDENCE_STORED, {EVIDENCE_DIGESTS: new})

    def trusted_evidence(self, incident_id: str) -> list[EvidenceItem]:
        """Stored evidence whose content still matches the digest recorded when it was stored. Anything edited in
        the database, or stored before digests were recorded, is left out (fail closed) and the audit says so."""
        stored = self.store.get_incident(incident_id).evidence
        status = check_integrity(stored, recorded_digests(self.audit.events(incident_id)))
        bad = {i: s.value for i, s in status.items() if s is not IntegrityStatus.OK}
        if bad:
            self._life.record(incident_id, AuditEventType.EVIDENCE_INTEGRITY_FAILED,
                              {"evidence_ids": sorted(bad), "status": bad, "action": "excluded"})
        return [e for e in stored if e.evidence_id not in bad]

    def _reinvestigate(self, incident: IncidentRecord, event: PipelineFailureEvent,
                       attestations: list[EvidenceItem]) -> TriageResult:
        ctx = TriageContext(
            incident_id=incident.incident_id, investigation_cycle=incident.investigation_cycle + 1,
            start_state=IncidentState.RE_INVESTIGATING,
            previously_failed_signatures=frozenset(incident.failed_signatures),
            evidence_after=event.failure_time, historical_evidence=self.trusted_evidence(incident.incident_id),
            attestations=attestations)
        with self._llm_scope(incident.registration):
            result = self._agent.triage(event, incident.registration, ctx)
            self._persist(result, event, incident.registration, incident)
        if result.report.incident_state is IncidentState.BLOCKED and incident.failed_signatures:
            self._life.escalate(incident.incident_id, "re-investigation found no safe action after a failed recovery")
        return result

    # ------------------------------------------------------------------ manual-fix loop (L10)

    def _require_engineer(self, principal: Principal | None, incident_id: str, action: str) -> Principal:
        if principal is None:
            self._life.record(incident_id, AuditEventType.AUTH_FAILURE, {"action": action, "reason": "unauthenticated"})
            raise UnauthenticatedError(f"{action} requires an authenticated principal")
        if principal.principal_type is not PrincipalType.HUMAN or not principal.roles & {Role.ENGINEER, Role.ADMIN}:
            self._life.record(incident_id, AuditEventType.AUTH_FAILURE,
                              {"action": action, "principal_id": principal.principal_id, "reason": "not permitted"})
            raise ForbiddenError(f"{principal.principal_id} cannot {action}")
        return principal

    def fix_applied(self, incident_id: str, principal: Principal | None, note: str) -> RecheckOutcome:
        """Record the engineer's attestation (MEDIUM reliability - not proof), then re-check Airflow read-only.
        Only fresh evidence that the fix worked leads on to re-investigation; the attestation alone never does."""
        engineer = self._require_engineer(principal, incident_id, "attest a fix")
        incident = self.store.get_incident(incident_id)
        if incident.state is not IncidentState.MANUAL_FIX_REQUIRED:
            raise PlanStateError(f"incident is {incident.state.value}; a fix can only be attested for MANUAL_FIX_REQUIRED")
        if not note or not note.strip():
            raise PlanStateError("a note describing the fix is required")
        now = self._clock()
        cycle = incident.investigation_cycle + 1
        attestation = EvidenceItem(
            evidence_id=f"ev-attest-{incident_id}-{cycle}", category=EvidenceCategory.OTHER,
            source=f"human_attestation:{engineer.principal_id}", platform=incident.event.platform, timestamp=now,
            execution_id=incident.event.execution_id, attempt_number=None,
            description=f"Engineer {engineer.principal_id} attests a fix was applied (attestation, not proof)",
            value={"note": note.strip()[:_MAX_NOTE], "attested_by": engineer.principal_id},
            reliability=Reliability.MEDIUM, sensitivity=Sensitivity.INTERNAL,
            provenance=Provenance(adapter="human", capability="fix_attestation", tool="fix_applied",
                                  source=f"POST /incidents/{incident_id}/fix-applied", collected_at=now,
                                  investigation_cycle=cycle),
            metadata={"pipeline_id": incident.event.pipeline_id, FIX_ATTESTATION: True, CAUSE_CLEARED_CANDIDATE: True,
                      "user_provided": True})
        self.store.save_incident(incident.model_copy(update={"attestations": [*incident.attestations, attestation]}))
        self._life.move(incident_id, IncidentState.AWAITING_FIX_CONFIRMATION, actor=engineer.audit_actor,
                        reason="engineer attested a fix")
        self._life.record(incident_id, AuditEventType.FIX_APPLIED_ATTESTED,
                          {"evidence_id": attestation.evidence_id, "note": note.strip()[:_MAX_NOTE],
                           "reliability": "MEDIUM", "proof": False}, actor=engineer.audit_actor)
        return self.recheck(incident_id, engineer)

    def recheck(self, incident_id: str, principal: Principal | None) -> RecheckOutcome:
        """Read Airflow again (read-only) and judge whether the attested fix worked. CONFIRMED -> full
        re-investigation (a rerun, if proposed, still needs its own approval). Otherwise the incident stays in
        AWAITING_FIX_CONFIRMATION and nothing runs. An incident waiting for its cause to clear (SPEC Z4.1) gets the
        waiting re-check instead."""
        engineer = self._require_engineer(principal, incident_id, "re-check a fix")
        if self.store.get_incident(incident_id).state is IncidentState.AWAITING_CAUSE_CLEARED:
            return self._cause_recheck(incident_id, actor=engineer.audit_actor, requested_by=engineer.principal_id)
        return self._recheck(incident_id, actor=engineer.audit_actor, requested_by=engineer.principal_id)

    def auto_cause_recheck(self, incident_id: str) -> RecheckOutcome:
        """The waiting re-check run by the WAIT_RECHECK_MINUTES sweeper (actor SYSTEM). It only reads; a cleared
        cause leads to re-investigation, and any plan still needs its own approval (SPEC Z4.1)."""
        return self._cause_recheck(incident_id, actor="SYSTEM", requested_by="SYSTEM:wait-recheck")

    def waiting_since(self, incident_id: str) -> datetime | None:
        """When the incident first started waiting for its cause to clear (its audit trail). A re-investigation that
        waits again never moves this, so the window is never extended."""
        for event in self.audit.events(incident_id):
            if (event.event_type is AuditEventType.INCIDENT_STATE_CHANGED
                    and event.payload.get("to") == IncidentState.AWAITING_CAUSE_CLEARED.value):
                return event.timestamp
        return None

    def _card_after_waiting(self, incident: IncidentRecord, summary: str) -> None:
        """Replace the waiting card so it no longer says the agent is waiting (code-written; no LLM request)."""
        card = self.cards.get(incident.incident_id)
        if card is None and self._card_source is not None:
            card = self._card_source(incident.incident_id)
        if card is None:
            return
        event = incident.event
        card = waiting_ended_card(card, summary, task=event.task_id or "(unknown task)",
                                  run=event.platform_run_id or event.execution_id, dag=event.pipeline_id,
                                  now=self._clock())
        self.audit.record(incident_id=incident.incident_id, actor="SYSTEM",
                          event_type=AuditEventType.SOLUTION_CARD_GENERATED, remediation_id=card.remediation_id,
                          payload={"fix_type": card.fix_type.value, "cycle": card.investigation_cycle,
                                   "steps": len(card.steps), "llm_written": [], "suggested_change": False,
                                   "draft_rejected": None, "waiting_ended": True})
        self.cards[incident.incident_id] = card
        if self._card_sink is not None:
            self._card_sink(card)

    def _cause_recheck(self, incident_id: str, *, actor: str, requested_by: str) -> RecheckOutcome:
        incident = self.store.get_incident(incident_id)
        if incident.state is not IncidentState.AWAITING_CAUSE_CLEARED:
            raise PlanStateError(f"incident is {incident.state.value}; only an incident waiting for its cause to "
                                 "clear gets this re-check")
        event = incident.event
        now = self._clock()
        cycle = incident.investigation_cycle + 1
        req = ReadRequest(pipeline_id=event.pipeline_id, execution_id=event.execution_id, task_id=event.task_id,
                          attempt_number=event.attempt_number, investigation_cycle=cycle,
                          declared_upstream=incident.registration.declared_upstream(event.task_id))
        freshness = FreshnessContext(pipeline_id=event.pipeline_id, execution_id=event.execution_id,
                                     attempt_number=event.attempt_number, investigation_cycle=cycle, now=now)
        fresh: list[EvidenceItem] = []
        run_still_failed: bool | None = None
        # read-only, the same reads the diagnosis used to look for cause-cleared evidence
        for read in (self._adapter.get_run_history, self._adapter.get_pipeline_state, self._adapter.get_upstream_status):
            try:
                result = read(req)
            except AdapterError:
                continue
            if result.status is ReadStatus.AVAILABLE:
                fresh.extend(result.evidence)
        for item in fresh:
            if item.metadata.get("state_kind") == "orchestrator_run_state" and isinstance(item.value, dict):
                run_still_failed = item.value.get("state") == "failed"
        fresh = EvidencePipeline().sanitize(EvidencePipeline.label(fresh, freshness))
        category = incident.category or FailureCategory.OTHER_UNKNOWN
        check = assess_wait(category=category, waiting=waiting_text(category), fresh=fresh,
                            failure_time=event.failure_time, run_still_failed=run_still_failed,
                            waiting_since=self.waiting_since(incident_id), now=now,
                            window=timedelta(hours=self.settings.wait_recheck_for_hours))
        self._life.record(incident_id, AuditEventType.CAUSE_RECHECK_COMPLETED,
                          {"verdict": check.verdict.value, "summary": check.summary, "looked_for": check.looked_for,
                           "found": check.found, "checked": check.checked, "evidence_ids": check.evidence_ids,
                           "requested_by": requested_by}, actor=actor)
        if check.verdict is WaitVerdict.STILL_WAITING:
            return RecheckOutcome(check=check, incident_state=self._life.state(incident_id))
        if check.verdict is WaitVerdict.ENDED:
            self._life.move(incident_id, IncidentState.MANUAL_FIX_REQUIRED, actor=actor, reason=check.summary)
            self._card_after_waiting(incident, check.summary)
            self._notify(outcome_notification(
                NotificationKind.ESCALATION, incident_id, "Stopped waiting for the cause to clear: a person decides",
                {"pipeline": event.pipeline_id, "task": event.task_id or "", "summary": check.summary,
                 "incident_state": IncidentState.MANUAL_FIX_REQUIRED.value}, self._ui))
            return RecheckOutcome(check=check, incident_state=self._life.state(incident_id))
        self._life.move(incident_id, IncidentState.RE_INVESTIGATING, actor=actor,
                        reason="cause-cleared evidence found while waiting")
        result = self._reinvestigate(incident, event, attestations=[])
        return RecheckOutcome(check=check, reinvestigation=result, incident_state=self._life.state(incident_id))

    def auto_recheck(self, incident_id: str) -> RecheckOutcome:
        """The same read-only re-check, run by the optional RECHECK_AUTO_MINUTES sweeper (actor SYSTEM). It only
        reads Airflow; a confirmed fix leads to re-investigation, and any rerun plan still needs its own approval."""
        return self._recheck(incident_id, actor="SYSTEM", requested_by="SYSTEM:auto-recheck")

    def _recheck(self, incident_id: str, *, actor: str, requested_by: str) -> RecheckOutcome:
        incident = self.store.get_incident(incident_id)
        if incident.state is not IncidentState.AWAITING_FIX_CONFIRMATION:
            raise PlanStateError(f"incident is {incident.state.value}; only a fix awaiting confirmation can be "
                                 "re-checked")
        event = incident.event
        now = self._clock()
        cycle = incident.investigation_cycle + 1
        req = ReadRequest(pipeline_id=event.pipeline_id, execution_id=event.execution_id, task_id=event.task_id,
                          attempt_number=event.attempt_number, investigation_cycle=cycle,
                          declared_upstream=incident.registration.declared_upstream(event.task_id))
        freshness = FreshnessContext(pipeline_id=event.pipeline_id, execution_id=event.execution_id,
                                     attempt_number=event.attempt_number, investigation_cycle=cycle, now=now)
        fresh: list[EvidenceItem] = []
        run_still_failed: bool | None = None
        for read in (self._adapter.get_run_history, self._adapter.get_pipeline_state):
            try:
                result = read(req)
            except AdapterError:
                continue
            if result.status is ReadStatus.AVAILABLE:
                fresh.extend(result.evidence)
        for item in fresh:
            if item.metadata.get("state_kind") == "orchestrator_run_state" and isinstance(item.value, dict):
                run_still_failed = item.value.get("state") == "failed"
        fresh = EvidencePipeline().sanitize(EvidencePipeline.label(fresh, freshness))
        original = {e.normalized_signal for e in incident.evidence
                    if e.normalized_signal and e.normalized_signal != "UNRECOGNIZED"}
        check = assess_fix(category=incident.category or FailureCategory.OTHER_UNKNOWN, task_id=event.task_id,
                           original_signals=original, fresh=fresh, failure_time=event.failure_time,
                           run_still_failed=run_still_failed)
        self._life.record(incident_id, AuditEventType.RECHECK_COMPLETED,
                          {"verdict": check.verdict.value, "summary": check.summary,
                           "looked_for": check.looked_for, "found": check.found, "checked": check.checked,
                           "still_unknown": check.still_unknown, "evidence_ids": check.evidence_ids,
                           "requested_by": requested_by}, actor=actor)
        if check.verdict is not FixVerdict.CONFIRMED:
            return RecheckOutcome(check=check, incident_state=self._life.state(incident_id))
        self._life.move(incident_id, IncidentState.RE_INVESTIGATING, reason="fix confirmed by fresh evidence")
        result = self._reinvestigate(incident, event, attestations=incident.attestations)
        return RecheckOutcome(check=check, reinvestigation=result, incident_state=self._life.state(incident_id))

    def request_approval(self, remediation_id: str, principal: Principal | None) -> list[str]:
        """A person who may not approve asks the pipeline's approvers to look. Notifies only; no state change."""
        plan = self.store.get_plan(remediation_id)
        if principal is None or principal.principal_type is not PrincipalType.HUMAN:
            raise ForbiddenError("only an authenticated HUMAN can request an approval")
        if (plan.approval_status is not ApprovalStatus.PENDING or plan.execution_status is not ExecutionStatus.NOT_EXECUTED):
            raise PlanStateError(f"plan is {plan.approval_status.value}/{plan.execution_status.value}; nothing to request")
        approvers = self.store.effective_registration(self.store.get_incident(plan.incident_id)).approver_ids
        self._life.record(plan.incident_id, AuditEventType.APPROVAL_REQUESTED,
                          {"requested_by": principal.principal_id, "reminder": True, "approvers": approvers},
                          actor=principal.audit_actor, remediation_id=remediation_id)
        self._notify(approval_request_notification(plan, self.approvals.required(plan), self._ui))
        return approvers

    def manual_close(self, incident_id: str, principal: Principal | None, note: str) -> IncidentState:
        engineer = self._require_engineer(principal, incident_id, "close an incident")
        if not note or not note.strip():
            raise PlanStateError("a closing note is required")
        self._life.record(incident_id, AuditEventType.MANUAL_CLOSE, {"note": note.strip()[:_MAX_NOTE]},
                          actor=engineer.audit_actor)
        self._life.move(incident_id, IncidentState.RESOLVED, actor=engineer.audit_actor, reason="closed manually")
        return IncidentState.RESOLVED

    # ------------------------------------------------------------------ kill switch + startup

    def halt(self, principal: Principal | None, reason: str) -> list[str]:
        """POST /admin/healing/halt: blocks every pending plan immediately (ADMIN only)."""
        if principal is None or principal.principal_type is not PrincipalType.HUMAN or not principal.has_role(Role.ADMIN):
            raise ForbiddenError("only a HUMAN ADMIN can halt healing")
        self.store.set_halted(True)
        blocked = []
        for plan in self.store.all_plans():
            if (plan.execution_status is ExecutionStatus.NOT_EXECUTED and plan.action_execution_id is None
                    and plan.approval_status in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED)):
                if not self.store.save_plan_if_unexecuted(revalidated(plan, execution_status=ExecutionStatus.BLOCKED,
                                                                      block_reason=f"healing halted: {reason}")):
                    continue  # it started executing meanwhile; that record is never overwritten (A-04)
                self._life.move_if_legal(plan.incident_id, IncidentState.BLOCKED, actor=principal.audit_actor,
                                         reason="healing halted", remediation_id=plan.remediation_id)
                blocked.append(plan.remediation_id)
        self.audit.record(incident_id="GLOBAL", actor=principal.audit_actor, event_type=AuditEventType.HEALING_HALTED,
                          payload={"reason": reason, "blocked_plans": blocked})
        return blocked

    # ------------------------------------------------------------------ owner idempotency declarations (SPEC F1)

    @staticmethod
    def _require_declarer(principal: Principal | None) -> Principal:
        if (principal is None or principal.principal_type is not PrincipalType.HUMAN
                or not (principal.has_role(Role.ENGINEER) or principal.has_role(Role.ADMIN))):
            raise ForbiddenError("only a HUMAN ENGINEER or ADMIN can declare, re-confirm or revoke an idempotency "
                                 "declaration")
        return principal

    def _record_declaration(self, event_type: AuditEventType, declaration: IdempotencyDeclaration,
                            principal: Principal, **extra: object) -> None:
        self.audit.record(
            incident_id=f"pipeline:{declaration.pipeline_id}", actor=principal.audit_actor, event_type=event_type,
            payload={"task_id": declaration.task_id, "principal": principal.principal_id,
                     "policy_digest": declaration.policy_digest, "declared_by": declaration.declared_by,
                     "declared_at": declaration.declared_at.isoformat(),
                     "valid_from": declaration.valid_from.isoformat(),
                     "expires_at": declaration.expires_at(self.settings.idempotency_declaration_days).isoformat(),
                     **extra})

    def declare_idempotency(self, pipeline_id: str, task_id: str, registration: PipelineRegistration,
                            principal: Principal | None, *, same_final_state: bool,
                            no_external_side_effects: bool) -> IdempotencyDeclaration:
        """SPEC F1: declarer and time come from the authenticated principal and the server clock only."""
        principal = self._require_declarer(principal)
        if task_id not in registration.task_policies:
            raise DeclarationError(f"task {task_id} has no registered execution policy in {pipeline_id}")
        refusal = refusal_reason(registration.task_policies[task_id])
        if refusal is not None:
            raise DeclarationError(refusal)
        try:
            declaration = IdempotencyDeclaration(
                pipeline_id=pipeline_id, task_id=task_id, declared_by=principal.principal_id,
                declared_at=self._clock(), policy_digest=policy_digest(registration.task_policies[task_id]),
                same_final_state=same_final_state, no_external_side_effects=no_external_side_effects)
        except ValueError as exc:
            raise DeclarationError(str(exc)) from exc
        self.store.save_declaration(declaration)
        self._record_declaration(AuditEventType.IDEMPOTENCY_DECLARED, declaration, principal)
        self._void_plans_using(pipeline_id, task_id, principal, "declared again")
        return declaration

    def reconfirm_idempotency(self, pipeline_id: str, task_id: str, registration: PipelineRegistration,
                              principal: Principal | None) -> IdempotencyDeclaration:
        principal = self._require_declarer(principal)
        current = self.store.get_declaration(pipeline_id, task_id)
        if current is None or current.revoked_at is not None:
            raise DeclarationError(f"task {task_id} has no active declaration to re-confirm; declare it instead")
        policy = registration.policy_for(task_id)
        refusal = refusal_reason(policy)
        if refusal is not None:
            raise DeclarationError(refusal)
        if current.policy_digest != policy_digest(policy):
            raise DeclarationError("the task's safety-relevant policy fields changed since it was declared; declare "
                                   "it again instead")
        updated = current.model_copy(update={"reconfirmed_at": self._clock(), "reconfirmed_by": principal.principal_id})
        self.store.save_declaration(updated)
        self._record_declaration(AuditEventType.IDEMPOTENCY_RECONFIRMED, updated, principal)
        self._void_plans_using(pipeline_id, task_id, principal, "re-confirmed")
        return updated

    def revoke_idempotency(self, pipeline_id: str, task_id: str, principal: Principal | None,
                           reason: str) -> IdempotencyDeclaration:
        principal = self._require_declarer(principal)
        if not reason or not reason.strip():
            raise DeclarationError("a reason is required to revoke a declaration")
        current = self.store.get_declaration(pipeline_id, task_id)
        if current is None or current.revoked_at is not None:
            raise DeclarationError(f"task {task_id} has no active declaration to revoke")
        updated = current.model_copy(update={"revoked_at": self._clock(), "revoked_by": principal.principal_id,
                                             "revoke_reason": reason.strip()[:500]})
        self.store.save_declaration(updated)
        self._record_declaration(AuditEventType.IDEMPOTENCY_REVOKED, updated, principal, reason=reason.strip()[:500])
        self._void_plans_using(pipeline_id, task_id, principal, "revoked")
        return updated

    # ------------------------------------------------------------------ declared check tasks (SPEC L9a)

    def _declared_checks(self, pipeline_id: str) -> list[tuple[CheckTaskDeclaration, TaskExecutionPolicy | None]]:
        """For verification: each check-task declaration with the check task's CURRENT policy, as they stand now."""
        registration = self.store.current_registration(pipeline_id)
        return [(d, registration.task_policies.get(d.task_id) if registration is not None else None)
                for d in self.store.check_declarations_for(pipeline_id)]

    def _require_check_declarer(self, principal: Principal | None) -> Principal:
        if (principal is None or principal.principal_type is not PrincipalType.HUMAN
                or not (principal.has_role(Role.ENGINEER) or principal.has_role(Role.ADMIN))):
            raise ForbiddenError("only a HUMAN ENGINEER or ADMIN can declare, re-confirm or revoke a check task")
        return principal

    def _check_refusal(self, pipeline_id: str, task_id: str, covered: list[str],
                       registration: PipelineRegistration) -> str | None:
        refusal = check_task_refusal(registration.task_policies.get(task_id))
        if refusal is not None:
            return refusal
        return graph_refusal(task_id, covered, self._adapter.task_graph(pipeline_id))  # GET only

    def _record_check(self, event_type: AuditEventType, declaration: CheckTaskDeclaration, principal: Principal,
                      **extra: object) -> None:
        self.audit.record(
            incident_id=f"pipeline:{declaration.pipeline_id}", actor=principal.audit_actor, event_type=event_type,
            payload={"task_id": declaration.task_id, "covered_task_ids": list(declaration.covered_task_ids),
                     "principal": principal.principal_id, "policy_digest": declaration.policy_digest,
                     "declared_by": declaration.declared_by, "declared_at": declaration.declared_at.isoformat(),
                     "valid_from": declaration.valid_from.isoformat(),
                     "expires_at": declaration.expires_at(self.settings.check_declaration_days).isoformat(),
                     **extra})

    def declare_check_task(self, pipeline_id: str, task_id: str, registration: PipelineRegistration,
                           principal: Principal | None, *, covered_task_ids: list[str], checks_covered_data: bool,
                           writes_nothing: bool, fails_when_check_fails: bool) -> CheckTaskDeclaration:
        """SPEC L9a: declarer and time come from the authenticated principal and the server clock only. A check-task
        declaration never touches a plan: it is not in any plan or hash and voids nothing."""
        principal = self._require_check_declarer(principal)
        covered = list(dict.fromkeys(covered_task_ids))
        try:
            declaration = CheckTaskDeclaration(
                pipeline_id=pipeline_id, task_id=task_id, covered_task_ids=covered,
                declared_by=principal.principal_id, declared_at=self._clock(),
                policy_digest=policy_digest(registration.policy_for(task_id)),
                checks_covered_data=checks_covered_data, writes_nothing=writes_nothing,
                fails_when_check_fails=fails_when_check_fails)
        except ValueError as exc:
            raise DeclarationError(str(exc)) from exc
        refusal = self._check_refusal(pipeline_id, task_id, covered, registration)
        if refusal is not None:
            raise DeclarationError(refusal)
        self.store.save_check_declaration(declaration)
        self._record_check(AuditEventType.CHECK_TASK_DECLARED, declaration, principal)
        return declaration

    def reconfirm_check_task(self, pipeline_id: str, task_id: str, registration: PipelineRegistration,
                             principal: Principal | None) -> CheckTaskDeclaration:
        principal = self._require_check_declarer(principal)
        current = self.store.get_check_declaration(pipeline_id, task_id)
        if current is None or current.revoked_at is not None:
            raise DeclarationError(f"task {task_id} has no active check-task declaration to re-confirm; declare it "
                                   "instead")
        if current.policy_digest != policy_digest(registration.policy_for(task_id)):
            raise DeclarationError("the check task's safety-relevant policy fields changed since it was declared; "
                                   "declare it again instead")
        refusal = self._check_refusal(pipeline_id, task_id, current.covered_task_ids, registration)
        if refusal is not None:
            raise DeclarationError(refusal)
        updated = current.model_copy(update={"reconfirmed_at": self._clock(), "reconfirmed_by": principal.principal_id})
        self.store.save_check_declaration(updated)
        self._record_check(AuditEventType.CHECK_TASK_RECONFIRMED, updated, principal)
        return updated

    def revoke_check_task(self, pipeline_id: str, task_id: str, principal: Principal | None,
                          reason: str) -> CheckTaskDeclaration:
        principal = self._require_check_declarer(principal)
        if not reason or not reason.strip():
            raise DeclarationError("a reason is required to revoke a check-task declaration")
        current = self.store.get_check_declaration(pipeline_id, task_id)
        if current is None or current.revoked_at is not None:
            raise DeclarationError(f"task {task_id} has no active check-task declaration to revoke")
        updated = current.model_copy(update={"revoked_at": self._clock(), "revoked_by": principal.principal_id,
                                             "revoke_reason": reason.strip()[:500]})
        self.store.save_check_declaration(updated)
        self._record_check(AuditEventType.CHECK_TASK_REVOKED, updated, principal, reason=reason.strip()[:500])
        return updated

    def registration_changed(self, old: PipelineRegistration | None, new: PipelineRegistration,
                             principal: Principal | None) -> list[str]:
        """A digested policy field of a declared task changed: plans resting on that declaration are voided (F1).
        Then (I22) every unexecuted pending or approved plan of the pipeline whose diagnosis-time registration is now
        stale is BLOCKED, so its incident can be diagnosed again instead of waiting on a plan that can never run."""
        blocked: list[str] = []
        if old is not None:
            for declaration in self.store.declarations_for(new.pipeline_id):
                task = declaration.task_id
                if policy_digest(old.policy_for(task)) != policy_digest(new.policy_for(task)):
                    blocked += self._void_plans_using(new.pipeline_id, task, principal,
                                                      "has changed safety-relevant policy fields")
        return blocked + self._void_stale_plans(new, principal)

    def _void_stale_plans(self, current: PipelineRegistration, principal: Principal | None) -> list[str]:
        actor = principal.audit_actor if principal is not None else "SYSTEM"
        blocked: list[str] = []
        for plan in self.store.all_plans():
            if (plan.target is None or plan.target.dag_id != current.pipeline_id
                    or plan.execution_status is not ExecutionStatus.NOT_EXECUTED or plan.action_execution_id is not None
                    or plan.approval_status not in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED)):
                continue
            diagnosed = self.store.get_incident(plan.incident_id).registration
            if not registration_stale(diagnosed, current):
                continue
            changes = registration_narrowed(diagnosed, current) + registration_changes(diagnosed, current)
            reason = "pipeline settings changed after the diagnosis: " + "; ".join(changes)
            if not self.store.save_plan_if_unexecuted(revalidated(plan, execution_status=ExecutionStatus.BLOCKED,
                                                                  block_reason=reason)):
                continue  # it started executing meanwhile; the live re-check still applies (A-04)
            self.audit.record(incident_id=plan.incident_id, actor=actor,
                              event_type=AuditEventType.PLAN_VOIDED_REGISTRATION_CHANGED,
                              remediation_id=plan.remediation_id,
                              payload={"reason": reason, "changes": changes,
                                       "healing_enabled": current.healing_enabled,
                                       "allowed_actions": [a.value for a in current.allowed_actions],
                                       "approver_ids": current.approver_ids})
            self._life.move_if_legal(plan.incident_id, IncidentState.BLOCKED, actor=actor, reason=reason,
                                     remediation_id=plan.remediation_id)
            blocked.append(plan.remediation_id)
        return blocked

    def _void_plans_using(self, pipeline_id: str, task_id: str, principal: Principal | None, what: str) -> list[str]:
        """SPEC F1: every unexecuted plan of the pipeline whose rerun safety used a declaration for this task is
        BLOCKED; a new plan needs a new triage."""
        condition_id = f"{DECLARATION_CONDITION_PREFIX}:{task_id}"
        actor = principal.audit_actor if principal is not None else "SYSTEM"
        reason = f"idempotency declaration changed: task {task_id} {what}"
        blocked: list[str] = []
        for plan in self.store.all_plans():
            if (plan.target is None or plan.target.dag_id != pipeline_id
                    or not any(c.condition_id == condition_id for c in plan.conditions)
                    or plan.execution_status is not ExecutionStatus.NOT_EXECUTED or plan.action_execution_id is not None
                    or plan.approval_status not in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED)):
                continue
            if not self.store.save_plan_if_unexecuted(revalidated(plan, execution_status=ExecutionStatus.BLOCKED,
                                                                  block_reason=reason)):
                continue  # it started executing meanwhile; the live re-check still applies (A-04)
            self.audit.record(incident_id=plan.incident_id, actor=actor,
                              event_type=AuditEventType.PLAN_VOIDED_DECLARATION_CHANGED,
                              remediation_id=plan.remediation_id, payload={"task_id": task_id, "reason": reason})
            self._life.move_if_legal(plan.incident_id, IncidentState.BLOCKED, actor=actor, reason=reason,
                                     remediation_id=plan.remediation_id)
            blocked.append(plan.remediation_id)
        return blocked

    def startup(self) -> list[ExecutionReport]:
        """Reconcile anything left QUEUED / RUNNING / UNCERTAIN. Never re-dispatches."""
        if self._executor is None:
            return []
        return [self._notify_outcome(self._after_execution(r)).execution or r
                for r in self._executor.reconcile_on_startup()]
