"""The healing executor (spec L8; invariants I1, I4, I6, I7, I8, I9, I13, I15, I16, I18).

Single entry point ``execute_approved(remediation_id)``:

1. load the persisted plan; recompute its hash; check approval validity and expiry (expiry is
   checked here, at execution time, not only by a sweeper);
2. policy validation (L6), then live-state re-validation (L7) - any failure -> BLOCKED;
3. write-ahead: atomic compare-and-set NOT_EXECUTED -> QUEUED with action_execution_id,
   idempotency_key = SHA-256(incident_id || plan_hash), approvals consumed - persisted before any
   HTTP call, so a plan executes at most once;
4. DRY_RUN records what would be cleared and calls nothing mutating; LIVE re-resolves the connection's write
   credentials and compares their version and fingerprint with the approval's (SPEC B5, L8: any difference ->
   BLOCKED, nothing sent, never retried), then dispatches once through the platform's RemediationExecutor, never
   auto-retried;
5. an ambiguous outcome is UNCERTAIN and is reconciled by reading state, never resent;
6. a confirmed dispatch is verified (L9).

Every step writes an audit event. Exceptions end in BLOCKED / FAILED / UNCERTAIN - never in a
silent partial success. Only api/ may import this module (architecture test).
"""

import hashlib
import uuid
from collections.abc import Callable
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel

from actions.lifecycle import Lifecycle
from actions.policy.engine import PolicyContext, PolicyDecision, PolicyEngine, declared_upstream_relied_on
from actions.revalidation.revalidator import LiveStateRevalidator
from actions.store import HealingStore, StoreError, revalidated
from actions.verification.verifier import Verifier, VerificationResult
from actions.write_access import CredentialBinding, WriteAccess, credential_checks, live_credential_problems
from adapters.base.interfaces import AdapterError, DispatchOutcome, PipelineAdapter, RemediationExecutor
from core.config import Settings
from core.logging_setup import get_logger
from core.models.base import utcnow
from core.models.enums import (
    ApprovalDecision,
    ApprovalStatus,
    AuditEventType,
    ExecutionMode,
    ExecutionStatus,
    IncidentState,
    VerificationStatus,
)
from core.models.remediation import ApprovalRecord, RemediationPlan, compute_plan_hash
from core.remediation.audit import AuditLog
from core.remediation.selector import CLEARABLE_STATES

_log = get_logger(__name__)

# Incident states in which an execution outcome may still be reconciled automatically.
_RECONCILABLE = frozenset({IncidentState.EXECUTION_UNCERTAIN, IncidentState.RECONCILING})

Outcome = Literal["REFUSED", "BLOCKED", "EXPIRED", "DRY_RUN", "DISPATCHED", "FAILED", "UNCERTAIN_ESCALATED"]


class ExecutionReport(BaseModel):
    remediation_id: str
    outcome: Outcome
    detail: str = ""
    plan: RemediationPlan | None = None
    verification: VerificationResult | None = None


def idempotency_key(incident_id: str, plan_hash: str) -> str:
    return hashlib.sha256(f"{incident_id}\x1f{plan_hash}".encode()).hexdigest()


class HealingExecutor:
    def __init__(
        self,
        *,
        store: HealingStore,
        audit: AuditLog,
        settings: Settings,
        policy: PolicyEngine,
        revalidator: LiveStateRevalidator,
        backend: RemediationExecutor,
        reader: PipelineAdapter,
        verifier: Verifier,
        clock: Callable[[], datetime] = utcnow,
        sleep: Callable[[float], None],
        write_access: WriteAccess | None = None,
        grants: Callable[[str], Any] | None = None,
    ) -> None:
        self._store = store
        self._grants = grants  # SPEC L5: who created each approver and gave them APPROVER (distinct people)
        self._write_access = write_access  # SPEC B5: the plan's own connection's write access (LIVE)
        self._audit = audit
        self._settings = settings
        self._policy = policy
        self._revalidator = revalidator
        self._backend = backend
        self._reader = reader
        self._verifier = verifier
        self._clock = clock
        self._sleep = sleep
        self._life = Lifecycle(store, audit)

    # ------------------------------------------------------------------ helpers

    def _save(self, plan: RemediationPlan, **updates: Any) -> RemediationPlan:
        updated = revalidated(plan, **updates)
        self._store.save_plan(updated)
        return updated

    def _record_quietly(self, plan: RemediationPlan, event: AuditEventType, payload: dict) -> None:
        """Audit on a path that must not raise (blocking / refusing). A failure is logged, never propagated."""
        try:
            self._life.record(plan.incident_id, event, payload, remediation_id=plan.remediation_id)
        except Exception as exc:
            _log.error("audit_event_unrecorded", extra={"remediation_id": plan.remediation_id,
                                                        "event_type": event.value, "error": type(exc).__name__})

    def _block(self, plan: RemediationPlan, reason: str, event: AuditEventType, payload: dict | None = None) -> ExecutionReport:
        """Fail closed: BLOCKED, audited, never executed. Never raises: a store or audit failure while blocking is
        logged and the outcome stays BLOCKED (Rule 7)."""
        _log.warning("execution_blocked", extra={"remediation_id": plan.remediation_id, "reason": reason})
        try:
            if plan.execution_status is ExecutionStatus.NOT_EXECUTED:
                blocked = revalidated(plan, execution_status=ExecutionStatus.BLOCKED, block_reason=reason)
                # Conditional: a stale copy never overwrites a plan another caller queued or dispatched (A-04).
                if self._store.save_plan_if_unexecuted(blocked):
                    plan = blocked
                else:
                    reason = f"{reason}; the persisted plan had already moved on and was left unchanged"
                    plan = self._store.get_plan(plan.remediation_id)
        except Exception as exc:  # recording the block must not turn it into anything else
            reason = f"{reason}; additionally failed to persist block: {type(exc).__name__}"
        self._record_quietly(plan, event, {"reason": reason, **(payload or {})})
        if event is not AuditEventType.EXECUTION_BLOCKED:
            self._record_quietly(plan, AuditEventType.EXECUTION_BLOCKED, {"reason": reason})
        try:
            self._life.move_if_legal(plan.incident_id, IncidentState.BLOCKED, reason=reason,
                                     remediation_id=plan.remediation_id)
        except Exception as exc:
            _log.error("incident_state_unrecorded", extra={"remediation_id": plan.remediation_id,
                                                           "error": type(exc).__name__})
        return ExecutionReport(remediation_id=plan.remediation_id, outcome="BLOCKED", detail=reason, plan=plan)

    def _approvals(self, plan: RemediationPlan) -> list[ApprovalRecord]:
        return [a for a in self._store.approvals_for(plan.remediation_id)
                if a.decision is ApprovalDecision.APPROVED and a.plan_version == plan.plan_version]

    # ------------------------------------------------------------------ entry point

    def execute_approved(self, remediation_id: str) -> ExecutionReport:
        try:
            plan = self._store.get_plan(remediation_id)
        except StoreError as exc:
            return ExecutionReport(remediation_id=remediation_id, outcome="REFUSED", detail=str(exc))

        # A plan executes at most once: anything already past NOT_EXECUTED is refused outright.
        if plan.execution_status is not ExecutionStatus.NOT_EXECUTED or plan.action_execution_id is not None:
            self._record_quietly(plan, AuditEventType.EXECUTION_BLOCKED,
                                 {"reason": f"duplicate submit refused; execution status {plan.execution_status.value}"})
            return ExecutionReport(remediation_id=remediation_id, outcome="REFUSED", plan=plan,
                                   detail=f"plan already {plan.execution_status.value}")

        # Rule 7: any error before the write-ahead succeeds (store, audit, policy, live read) ends in BLOCKED.
        # Nothing has been dispatched at that point, so blocking is always safe.
        try:
            prepared = self._prepare(plan)
        except Exception as exc:
            _log.error("execution_prepare_error", extra={"remediation_id": remediation_id,
                                                         "error": type(exc).__name__})
            return self._block(plan, f"healing path error before dispatch ({type(exc).__name__}: {exc}); "
                                     "nothing was dispatched", AuditEventType.EXECUTION_BLOCKED)
        if isinstance(prepared, ExecutionReport):
            return prepared
        queued, key, approval_ids = prepared
        try:
            self._life.record(queued.incident_id, AuditEventType.EXECUTION_QUEUED,
                              {"action_execution_id": queued.action_execution_id, "idempotency_key": key,
                               "consumed_approval_ids": approval_ids, "mode": queued.execution_mode.value,
                               "task_instances": [t.model_dump() for t in queued.task_instances_to_clear]},
                              remediation_id=remediation_id)
        except Exception as exc:  # cannot audit the queue: do not dispatch; the queued copy is current, block it
            reason = f"could not audit EXECUTION_QUEUED ({type(exc).__name__}); nothing was dispatched"
            try:
                queued = self._save(queued, execution_status=ExecutionStatus.BLOCKED, block_reason=reason)
            except Exception:
                _log.error("queued_plan_left_for_reconciliation", extra={"remediation_id": remediation_id})
            try:
                self._life.move_if_legal(queued.incident_id, IncidentState.BLOCKED, reason=reason,
                                         remediation_id=remediation_id)
            except Exception:
                _log.error("incident_state_unrecorded", extra={"remediation_id": remediation_id})
            return ExecutionReport(remediation_id=remediation_id, outcome="BLOCKED", detail=reason, plan=queued)

        if queued.execution_mode is ExecutionMode.DRY_RUN:
            return self._dry_run(queued)
        binding = self._pre_dispatch_check(queued, approval_ids)
        if isinstance(binding, ExecutionReport):
            return binding
        return self._dispatch(queued, binding)

    def _prepare(self, plan: RemediationPlan) -> "ExecutionReport | tuple[RemediationPlan, str, list[str]]":
        """Approval, expiry, hash, policy, live re-validation and the write-ahead. Returns a report when the plan
        must not run, else (queued plan, idempotency key, consumed approval ids). Any exception is the caller's
        to turn into BLOCKED."""
        remediation_id = plan.remediation_id
        if plan.approval_status is not ApprovalStatus.APPROVED:
            return self._block(plan, f"plan is {plan.approval_status.value}; only APPROVED plans can execute",
                               AuditEventType.EXECUTION_BLOCKED)
        try:
            incident = self._store.get_incident(plan.incident_id)
            approvals = self._approvals(plan)
        except Exception as exc:
            return self._block(plan, f"approval lookup failed: {type(exc).__name__}: {exc}",
                               AuditEventType.EXECUTION_BLOCKED)
        try:
            # I22: the diagnosis-time registration AND the current one must both allow it (a switch turned off later
            # wins); never the diagnosis-time copy alone. Unreadable -> BLOCKED (Rule 7).
            current = self._store.current_registration(incident.event.pipeline_id)  # one read (its connection, B5)
            registration = self._store.effective_registration(incident, current)
            relied = declared_upstream_relied_on(plan, incident.evidence)
        except Exception as exc:
            return self._block(plan, f"pipeline registration unreadable: {type(exc).__name__}: {exc}",
                               AuditEventType.EXECUTION_BLOCKED)

        now = self._clock()
        if not approvals:
            return self._block(plan, "no approval records for this plan version", AuditEventType.EXECUTION_BLOCKED)
        if now >= plan.expires_at or any(a.is_expired(now) for a in approvals):
            expired = revalidated(plan, approval_status=ApprovalStatus.EXPIRED, execution_status=ExecutionStatus.BLOCKED,
                                  block_reason="approval expired before execution")
            if not self._store.save_plan_if_unexecuted(expired):
                return self._refuse_moved_on(plan, "approval expired, but the persisted plan had already moved on")
            plan = expired
            self._life.record(plan.incident_id, AuditEventType.APPROVAL_EXPIRED,
                              {"expires_at": plan.expires_at.isoformat(), "checked_at": now.isoformat()},
                              remediation_id=remediation_id)
            self._life.record(plan.incident_id, AuditEventType.EXECUTION_BLOCKED, {"reason": "approval expired"},
                              remediation_id=remediation_id)
            self._life.move_if_legal(plan.incident_id, IncidentState.EXPIRED, reason="approval expired",
                                     remediation_id=remediation_id)
            return ExecutionReport(remediation_id=remediation_id, outcome="EXPIRED", plan=plan,
                                   detail="approval expired; never executed")

        recomputed = compute_plan_hash(plan)
        mismatched = [a.approval_id for a in approvals if a.plan_hash != recomputed]
        if mismatched or not plan.hash_is_current():
            return self._block(plan, "plan hash mismatch: the persisted plan no longer matches the approved hash",
                               AuditEventType.EXECUTION_BLOCKED,
                               {"recomputed_hash": recomputed, "approval_ids": mismatched})

        # ---------------------------------------------------------- L6 policy
        self._life.move(plan.incident_id, IncidentState.POLICY_VALIDATING, remediation_id=remediation_id)
        try:
            ctx = PolicyContext(incident_id=incident.incident_id, pipeline_id=incident.event.pipeline_id,
                                execution_id=incident.event.execution_id, category=incident.category,
                                executions_for_incident=self._store.executions_for_chain(plan.incident_id),
                                actions_for_dag_last_hour=self._store.actions_for_dag_last_hour(
                                    plan.target.dag_id if plan.target else "", now),
                                halted=self._store.is_halted(), task_id=incident.event.task_id,
                                relied_declared_upstream=relied,
                                approver_grants={} if self._grants is None else
                                {a.decided_by: self._grants(a.decided_by) for a in approvals})
            decision = self._policy.validate(plan, approvals, registration, ctx, now)
            # SPEC B5 (LIVE): the counted approvals' write access must still hold, resolved and fingerprinted now
            counted = [a for a in approvals if a.approval_id in decision.approval_ids]
            checks = decision.checks + self._credential_checks(registration, current, counted)
            decision = PolicyDecision(allowed=all(c.passed for c in checks), checks=checks,
                                      approval_ids=decision.approval_ids)
        except Exception as exc:
            return self._block(plan, f"policy validation error: {type(exc).__name__}: {exc}",
                               AuditEventType.POLICY_BLOCKED)
        if not decision.allowed:
            return self._block(plan, decision.block_reason or "policy refused", AuditEventType.POLICY_BLOCKED,
                               {"checks": [c.model_dump() for c in decision.checks if not c.passed]})
        self._life.record(plan.incident_id, AuditEventType.POLICY_VALIDATED,
                          {"checks": [c.name for c in decision.checks], "approval_ids": decision.approval_ids},
                          remediation_id=remediation_id)
        used = [a for a in approvals if a.approval_id in decision.approval_ids]

        # ---------------------------------------------------------- L7 live re-validation
        self._life.move(plan.incident_id, IncidentState.REVALIDATING, remediation_id=remediation_id)
        try:  # re-read the registration and the halt flag: either may have changed since policy (I22)
            current = self._store.current_registration(incident.event.pipeline_id)
            registration = self._store.effective_registration(incident, current)
            halted = self._store.is_halted()
            fresh = self._policy.registration_checks(plan, registration, ctx.model_copy(update={"halted": halted}))
            fresh += self._credential_checks(registration, current, used)  # resolved and fingerprinted again (L7)
        except Exception as exc:
            return self._block(plan, f"pipeline registration unreadable at the live re-check: "
                                     f"{type(exc).__name__}: {exc}", AuditEventType.REVALIDATION_BLOCKED)
        refused = [c for c in fresh if not c.passed]
        if refused:
            return self._block(plan, "; ".join(f"{c.name}: {c.detail}" for c in refused),
                               AuditEventType.REVALIDATION_BLOCKED, {"checks": [c.model_dump() for c in refused]})
        live = self._revalidator.revalidate(plan, used, registration, halted=halted)
        if not live.passed:
            return self._block(plan, live.block_reason or "live re-validation failed",
                               AuditEventType.REVALIDATION_BLOCKED,
                               {"checks": [c.model_dump() for c in live.checks if not c.passed]})
        self._life.record(plan.incident_id, AuditEventType.LIVE_STATE_REVALIDATED,
                          {"checks": [c.name for c in live.checks], "concurrency": live.concurrency.value,
                           "fresh_rerun_safety": live.fresh_rerun_safety.value if live.fresh_rerun_safety else None},
                          remediation_id=remediation_id)

        # ---------------------------------------------------------- write-ahead (compare-and-set)
        self._life.move(plan.incident_id, IncidentState.EXECUTING, remediation_id=remediation_id)
        key = idempotency_key(plan.incident_id, recomputed)
        execution_id = f"aex-{uuid.uuid4().hex[:16]}"
        try:
            queued = self._store.write_ahead(remediation_id, expected_hash=recomputed,
                                             approval_ids=decision.approval_ids, action_execution_id=execution_id,
                                             idempotency_key=key, now=now)
        except Exception as exc:
            return self._block(plan, f"write-ahead failed: {type(exc).__name__}: {exc}",
                               AuditEventType.EXECUTION_BLOCKED)
        if queued is None:
            # Another caller won (or the plan changed): its record is the truth; never overwrite it (A-04).
            return self._refuse_moved_on(plan, "write-ahead compare-and-set refused (already queued, consumed or "
                                               "changed); nothing was dispatched by this call")
        return queued, key, decision.approval_ids

    def _credential_checks(self, registration: Any, current: Any, approvals: list[ApprovalRecord]) -> list:
        """``registration`` is the effective one (its connection is the diagnosis-time connection, I22)."""
        return credential_checks(self._settings, self._write_access,
                                 diagnosis_connection=registration.connection_id,
                                 current_connection=current.connection_id if current is not None else None,
                                 approvals=approvals)

    def _pre_dispatch_check(self, plan: RemediationPlan,
                            approval_ids: list[str]) -> "CredentialBinding | None | ExecutionReport":
        """SPEC B5, L8: after the write-ahead and immediately before the first request to Airflow, resolve the
        connection's write credentials again and compare version and fingerprint with the consumed approvals. Any
        difference, or any failure, is BLOCKED: nothing is sent, and the write-ahead record stays, so the plan can
        never be retried."""
        try:
            incident = self._store.get_incident(plan.incident_id)
            current = self._store.current_registration(incident.event.pipeline_id)
            diagnosed = self._store.effective_registration(incident, current)
            consumed = [a for a in self._store.approvals_for(plan.remediation_id) if a.approval_id in approval_ids]
            binding, problems = live_credential_problems(
                self._settings, self._write_access, diagnosis_connection=diagnosed.connection_id,
                current_connection=current.connection_id if current is not None else None, approvals=consumed,
                probe=False)
            if not consumed:
                problems = [*problems, "the consumed approvals could not be read"]
        except Exception as exc:  # Rule 7
            binding, problems = None, [f"pre-dispatch credential check failed ({type(exc).__name__})"]
        if not problems:
            return binding
        reason = "pre-dispatch credential check: " + "; ".join(problems) + "; nothing was sent"
        _log.warning("execution_blocked", extra={"remediation_id": plan.remediation_id, "reason": reason})
        try:
            plan = self._save(plan, execution_status=ExecutionStatus.BLOCKED, block_reason=reason,
                              execution_completed_at=self._clock())
        except Exception:
            _log.error("queued_plan_left_for_reconciliation", extra={"remediation_id": plan.remediation_id})
        self._record_quietly(plan, AuditEventType.EXECUTION_BLOCKED,
                             {"reason": reason, "stage": "pre_dispatch", "nothing_sent": True})
        try:
            self._life.move_if_legal(plan.incident_id, IncidentState.BLOCKED, reason=reason,
                                     remediation_id=plan.remediation_id)
        except Exception:
            _log.error("incident_state_unrecorded", extra={"remediation_id": plan.remediation_id})
        return ExecutionReport(remediation_id=plan.remediation_id, outcome="BLOCKED", detail=reason, plan=plan)

    def _refuse_moved_on(self, plan: RemediationPlan, reason: str) -> ExecutionReport:
        """This call does nothing because the persisted plan moved on. Audited; the plan is not touched."""
        _log.warning("execution_refused_plan_moved_on", extra={"remediation_id": plan.remediation_id})
        self._record_quietly(plan, AuditEventType.EXECUTION_BLOCKED, {"reason": reason, "plan_left_unchanged": True})
        try:
            current = self._store.get_plan(plan.remediation_id)
        except Exception:
            current = plan
        return ExecutionReport(remediation_id=plan.remediation_id, outcome="REFUSED", plan=current, detail=reason)

    # ------------------------------------------------------------------ DRY_RUN

    def _dry_run(self, plan: RemediationPlan) -> ExecutionReport:
        would = [f"{t.task_id}" + (f"[{t.map_index}]" if t.map_index is not None else "") +
                 f" (try {t.try_number}, {t.observed_state})" for t in plan.task_instances_to_clear]
        target = plan.target
        result = {"mode": "DRY_RUN", "dispatched": False,
                  "would_have": f"cleared {len(would)} task instance(s) in "
                                f"{target.dag_id if target else '?'}/{target.dag_run_id if target else '?'}",
                  "dry_run_listing": would}
        plan = self._save(plan, execution_status=ExecutionStatus.NOT_EXECUTED, execution_result=result,
                          execution_completed_at=self._clock())
        self._life.record(plan.incident_id, AuditEventType.EXECUTION_DRY_RUN, result, remediation_id=plan.remediation_id)
        self._life.escalate(plan.incident_id, "DRY_RUN complete: nothing was dispatched; a human decides next steps",
                            remediation_id=plan.remediation_id)
        return ExecutionReport(remediation_id=plan.remediation_id, outcome="DRY_RUN", plan=plan,
                               detail=result["would_have"])

    # ------------------------------------------------------------------ LIVE

    def _dispatch(self, plan: RemediationPlan, binding: CredentialBinding | None = None) -> ExecutionReport:
        plan = self._save(plan, execution_status=ExecutionStatus.RUNNING, execution_started_at=self._clock())
        try:
            outcome = self._backend.dispatch(plan)
        except Exception as exc:  # the request may or may not have gone out: never resend
            outcome = DispatchOutcome(accepted=False, ambiguous=True, detail=f"dispatch raised {type(exc).__name__}: {exc}")

        result = {"detail": outcome.detail, "preflight": outcome.preflight, "sent": outcome.sent,
                  "listing_matches_plan": outcome.listing_matches_plan, "response": outcome.raw_response}
        if outcome.ambiguous:
            plan = self._save(plan, execution_status=ExecutionStatus.UNCERTAIN, execution_result=result)
            self._life.record(plan.incident_id, AuditEventType.EXECUTION_UNCERTAIN, result,
                              remediation_id=plan.remediation_id)
            self._life.move(plan.incident_id, IncidentState.EXECUTION_UNCERTAIN, reason=outcome.detail,
                            remediation_id=plan.remediation_id)
            return self.reconcile(plan.remediation_id)
        if not outcome.accepted:
            if outcome.credentials_rejected is not None and self._write_access is not None:
                try:  # SPEC B5: the connection's write access is no longer verified
                    self._write_access.credentials_rejected(outcome.credentials_rejected)
                except Exception as exc:
                    _log.error("write_access_reset_failed", extra={"remediation_id": plan.remediation_id,
                                                                   "error": type(exc).__name__})
            if not outcome.sent:
                plan = self._save(plan, execution_status=ExecutionStatus.BLOCKED, execution_result=result,
                                  block_reason=f"nothing was cleared: {outcome.detail}",
                                  execution_completed_at=self._clock())
                self._life.record(plan.incident_id, AuditEventType.EXECUTION_BLOCKED, result,
                                  remediation_id=plan.remediation_id)
                self._life.move(plan.incident_id, IncidentState.BLOCKED, reason=outcome.detail,
                                remediation_id=plan.remediation_id)
                return ExecutionReport(remediation_id=plan.remediation_id, outcome="BLOCKED", plan=plan,
                                       detail=outcome.detail)
            plan = self._save(plan, execution_status=ExecutionStatus.FAILED, execution_result=result,
                              execution_completed_at=self._clock())
            self._life.record(plan.incident_id, AuditEventType.EXECUTION_FAILED, result,
                              remediation_id=plan.remediation_id)
            self._life.escalate(plan.incident_id, f"dispatch refused by the platform: {outcome.detail}",
                                remediation_id=plan.remediation_id)
            return ExecutionReport(remediation_id=plan.remediation_id, outcome="FAILED", plan=plan, detail=outcome.detail)

        plan = self._save(plan, execution_status=ExecutionStatus.SUCCESS, dispatch_confirmed=True,
                          execution_result=result, execution_completed_at=self._clock())
        self._life.record(plan.incident_id, AuditEventType.EXECUTION_DISPATCHED,
                          {"action_execution_id": plan.action_execution_id,
                           "cleared": [t.model_dump() for t in outcome.cleared],
                           "listing_matches_plan": outcome.listing_matches_plan,
                           # SPEC B4 attribution: which connection and credential version (never the fingerprint)
                           **({"connection_id": binding.connection_id,
                               "credential_version": binding.credential_version} if binding else {})},
                          remediation_id=plan.remediation_id)
        self._life.move(plan.incident_id, IncidentState.VERIFYING, reason="dispatch confirmed",
                        remediation_id=plan.remediation_id)
        return self._verify(plan)

    # ------------------------------------------------------------------ verification

    def _verify(self, plan: RemediationPlan) -> ExecutionReport:
        self._life.record(plan.incident_id, AuditEventType.VERIFICATION_STARTED,
                          {"poll_seconds": self._settings.verify_poll_seconds,
                           "timeout_seconds": self._settings.verify_timeout_seconds},
                          remediation_id=plan.remediation_id)

        def on_extend(detail: str) -> None:
            self._life.record(plan.incident_id, AuditEventType.VERIFICATION_INCONCLUSIVE,
                              {"detail": detail, "action": "extending the verification window once"},
                              remediation_id=plan.remediation_id)

        try:
            verification = self._verifier.verify(plan, on_extend=on_extend)
        except Exception as exc:
            verification = VerificationResult(status=VerificationStatus.INCONCLUSIVE,
                                              detail=f"verification error: {type(exc).__name__}: {exc}")
        plan = self._save(plan, verification_status=verification.status, verification_depth=verification.depth,
                          verification_result=verification.as_record())
        event = {VerificationStatus.VERIFIED: AuditEventType.VERIFICATION_PASSED,
                 VerificationStatus.RECOVERY_FAILED: AuditEventType.VERIFICATION_FAILED}.get(
            verification.status, AuditEventType.VERIFICATION_INCONCLUSIVE)
        self._life.record(plan.incident_id, event, verification.as_record(), remediation_id=plan.remediation_id)
        return ExecutionReport(remediation_id=plan.remediation_id, outcome="DISPATCHED", plan=plan,
                               verification=verification, detail=verification.detail)

    # ------------------------------------------------------------------ reconciliation

    def _evidence_of_clear(self, plan: RemediationPlan) -> bool | None:
        """True: every enumerated instance shows the clear; False: none or only some do; None: unreadable."""
        if plan.target is None:
            return None
        try:
            snapshot = self._reader.get_run_snapshot(plan.target.dag_id, plan.target.dag_run_id)
        except AdapterError:
            return None
        if snapshot is None or snapshot.run_state is None:
            return None
        live = {ti.key: ti for ti in snapshot.task_instances}
        shown = [ref.key in live and ((live[ref.key].try_number or 0) > ref.try_number
                                      or live[ref.key].state not in CLEARABLE_STATES)
                 for ref in plan.task_instances_to_clear]
        return all(shown)

    def reconcile(self, remediation_id: str) -> ExecutionReport:
        """Resolve an UNCERTAIN dispatch by reading state. Never re-dispatches."""
        plan = self._store.get_plan(remediation_id)
        if self._life.state(plan.incident_id) not in _RECONCILABLE:
            return ExecutionReport(remediation_id=remediation_id, outcome="REFUSED", plan=plan,
                                   detail=f"incident is {self._life.state(plan.incident_id).value}; not reconciling")
        self._life.record(plan.incident_id, AuditEventType.RECONCILIATION_STARTED,
                          {"attempts": self._settings.reconcile_attempts,
                           "interval_seconds": self._settings.reconcile_interval_seconds},
                          remediation_id=remediation_id)
        if self._life.state(plan.incident_id) is IncidentState.EXECUTION_UNCERTAIN:
            self._life.move(plan.incident_id, IncidentState.RECONCILING, remediation_id=remediation_id)
        verdict: bool | None = None
        for attempt in range(1, self._settings.reconcile_attempts + 1):
            verdict = self._evidence_of_clear(plan)
            if verdict:
                break
            if attempt < self._settings.reconcile_attempts:
                self._sleep(self._settings.reconcile_interval_seconds)
        if verdict:
            plan = self._save(plan, execution_status=ExecutionStatus.SUCCESS, dispatch_confirmed=True,
                              execution_completed_at=self._clock())
            self._life.record(plan.incident_id, AuditEventType.RECONCILIATION_COMPLETED,
                              {"outcome": "dispatch confirmed by observed state"}, remediation_id=remediation_id)
            self._life.move(plan.incident_id, IncidentState.VERIFYING, reason="reconciled: the clear took effect",
                            remediation_id=remediation_id)
            return self._verify(plan)
        detail = ("state unreadable" if verdict is None else "no evidence the clear took effect") + \
            "; not resent - a human must decide (any new attempt needs a new plan version and approval)"
        self._life.record(plan.incident_id, AuditEventType.RECONCILIATION_COMPLETED,
                          {"outcome": "unresolved", "detail": detail}, remediation_id=remediation_id)
        self._life.escalate(plan.incident_id, f"uncertain execution: {detail}", remediation_id=remediation_id)
        return ExecutionReport(remediation_id=remediation_id, outcome="UNCERTAIN_ESCALATED", plan=plan, detail=detail)

    def reconcile_on_startup(self) -> list[ExecutionReport]:
        """Plans found QUEUED, RUNNING or UNCERTAIN (e.g. after a crash) are reconciled, never re-dispatched."""
        reports = []
        for plan in self._store.plans_with_status(
                {ExecutionStatus.QUEUED, ExecutionStatus.RUNNING, ExecutionStatus.UNCERTAIN}):
            if self._life.state(plan.incident_id) not in _RECONCILABLE | {IncidentState.EXECUTING}:
                continue  # already escalated to a human (or otherwise settled): leave it for them
            found = plan.execution_status
            if found is not ExecutionStatus.UNCERTAIN:
                plan = self._save(plan, execution_status=ExecutionStatus.UNCERTAIN)
            self._life.record(plan.incident_id, AuditEventType.EXECUTION_UNCERTAIN,
                              {"reason": f"found {found.value} at startup; outcome unknown"},
                              remediation_id=plan.remediation_id)
            self._life.move_if_legal(plan.incident_id, IncidentState.EXECUTION_UNCERTAIN,
                                     reason="startup reconciliation", remediation_id=plan.remediation_id)
            reports.append(self.reconcile(plan.remediation_id))
        return reports
