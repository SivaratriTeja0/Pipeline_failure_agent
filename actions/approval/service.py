"""Approval service (spec L5, C10; invariants I2, I4, I5).

- Identity comes only from the authenticated ``Principal`` handed in by the API layer. Identity
  fields found in a request body are discarded and logged as suspicious.
- Only HUMAN principals that hold APPROVER and are listed in the pipeline's approver_ids, in the registration at
  diagnosis and the one saved now, can approve (SPEC L5, A8). The ADMIN role is never a ground for approval, in any
  mode. Listed approvers and ADMINs may reject. SERVICE principals (the agent included) never can.
- HIGH risk counts approvals by distinct people (actions/approval/distinct.py).
- The hash in the ApprovalRecord is recomputed by the server from the persisted plan. The hash
  the engineer saw is used only to detect a stale view (StaleViewError -> HTTP 409).
- Every condition must be acknowledged. HIGH risk needs HIGH_RISK_APPROVALS distinct approvers.
- Expiry is enforced here and again at execution time. Plan edits create a new version and void
  every prior approval (records are bound to version + hash).
"""

import uuid
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from typing import Any

from pydantic import BaseModel, Field, ValidationError

from actions.approval.distinct import countable, not_counted
from actions.lifecycle import Lifecycle
from actions.policy.engine import declared_upstream_relied_on
from actions.store import HealingStore, IncidentRecord, revalidated
from actions.write_access import WriteAccess, live_credential_problems
from core.config import Settings
from core.models.auth import Principal
from core.models.base import StrictModel, utcnow
from core.models.enums import (
    ApprovalDecision,
    ApprovalStatus,
    AuditEventType,
    ExecutionStatus,
    IncidentState,
    PrincipalType,
    RemediationClass,
    RiskLevel,
    Role,
)
from core.models.pipeline import PipelineRegistration, registration_changes
from core.models.remediation import HASH_PATTERN, ApprovalRecord, PlanCondition, RemediationPlan, compute_plan_hash
from core.remediation.conditions import CODE_CONDITION_RULES, condition_changes
from core.remediation.audit import AuditLog
from core.remediation.hashing import revise_plan
from core.remediation.risk import compute_risk_level, required_approvals
from security.auth import PrincipalGrants

ADDED_AFTER_DIAGNOSIS = ("You were added as an approver after this diagnosis: diagnose the run again to approve.")
ADMIN_IS_NOT_APPROVAL = ("the ADMIN role does not allow approving: only a HUMAN APPROVER listed for this pipeline "
                         "may approve (SPEC L5)")

# Body keys that would claim an identity. They are never used; their presence is suspicious.
IDENTITY_FIELDS = frozenset({
    "approved_by", "decided_by", "approver", "approver_id", "principal", "principal_id", "principal_type",
    "user", "user_id", "username", "identity", "actor", "role", "roles", "rejected_by", "cancelled_by",
})
# SPEC C10: the write access an approval is bound to is recorded by the server. The same fields in a body are never
# used; their presence is suspicious.
SERVER_BOUND_FIELDS = frozenset({"connection_id", "credential_version", "credential_fingerprint"})
# A revision may change only descriptive / additive fields. Executable fields come from the selector.
EDITABLE_FIELDS = frozenset({"conditions", "preconditions", "expected_effect"})
_MAX_TEXT = 2000


class ApprovalError(RuntimeError):
    """A refused approval operation. ``status`` mirrors the HTTP status the API layer returns."""

    status = 422

    def __init__(self, message: str) -> None:
        super().__init__(message)


class UnauthenticatedError(ApprovalError):
    status = 401


class ForbiddenError(ApprovalError):
    status = 403


class StaleViewError(ApprovalError):
    """The engineer approved a plan version/hash that is no longer current (HTTP 409)."""

    status = 409


class PlanStateError(ApprovalError):
    status = 409


class PlanExpiredError(ApprovalError):
    status = 410


class ApprovalRequest(StrictModel):
    """POST /remediation/{id}/approve body. There is deliberately no identity field."""

    plan_version: int = Field(ge=1)
    displayed_plan_hash: str = Field(pattern=HASH_PATTERN)
    conditions_acknowledged: list[str] = Field(default_factory=list)
    comment: str | None = Field(default=None, max_length=_MAX_TEXT)


class ApprovalOutcome(BaseModel):
    plan: RemediationPlan
    record: ApprovalRecord | None = None
    complete: bool = False
    approvals: int = 0
    required: int = 1


_RISK_ORDER = (RiskLevel.LOW, RiskLevel.MEDIUM, RiskLevel.HIGH)


def risk_raised(plan: RemediationPlan, registration: PipelineRegistration) -> str | None:
    """Why the plan can no longer be approved because the pipeline's environment now gives it a higher risk than its
    own (policy's risk_not_raised would block it), or None."""
    if plan.recovery_scope is None:
        return None
    derived = compute_risk_level(registration.environment, plan.recovery_scope)
    if _RISK_ORDER.index(derived) <= _RISK_ORDER.index(plan.risk_level):
        return None
    return (f"the pipeline's environment now gives this plan {derived.value} risk, above its {plan.risk_level.value}; "
            "policy would block it, so it cannot be approved. Diagnose again for a plan at the current risk")


def blocking_reasons(settings: Settings, store: HealingStore, incident: IncidentRecord,
                     plan: RemediationPlan | None, write_access: WriteAccess | None = None) -> list[str]:
    """Why ``plan`` would be blocked by policy now, in plain words (SPEC L5, I22, B5). Approval is refused while any
    holds (HTTP 409, nothing recorded); the UI shows the same list. Empty when nothing blocks. Policy and the live
    re-check still decide at execution time. Write access (LIVE) is evaluated without reading Airflow here; the
    approval itself also checks that Airflow is reachable."""
    reg = store.effective_registration(incident)  # diagnosis-time AND current settings
    reasons: list[str] = []
    if not settings.healing_enabled:
        # a server setting: only the operator can change it
        reasons.append("healing is turned off for the whole server (HEALING_ENABLED is false): ask the person who "
                       "runs this agent")
    current = store.current_registration(incident.event.pipeline_id)
    if current is None or not current.healing_enabled:
        reasons.append(f"healing is off for pipeline {reg.pipeline_id}")
    # Compared with the combined registration, never the diagnosis-time copy directly (I22): what is on or declared
    # now but not in the combined one was off or absent at diagnosis, so the same reasons result.
    reasons += registration_changes(reg, current)
    if plan is not None and plan.action_type is not None and plan.action_type not in reg.allowed_actions:
        reasons.append(f"{plan.action_type.value} is not in this pipeline's allowed actions")
    if not reg.approver_ids:
        reasons.append(f"pipeline {reg.pipeline_id} lists no approvers")
    if store.is_halted():
        reasons.append("healing was halted by an administrator")
    if plan is not None and plan.execution_mode.value == "LIVE":
        _, problems = live_credential_problems(  # reg keeps the diagnosis-time connection (I22)
            settings, write_access, diagnosis_connection=reg.connection_id,
            current_connection=current.connection_id if current is not None else None, probe=False)
        reasons += problems
    if plan is not None:
        if raised := risk_raised(plan, reg):
            reasons.append(raised)
        declared = reg.declared_upstream(incident.event.task_id)
        gone = [d for d in declared_upstream_relied_on(plan, incident.evidence) if d not in declared]
        if gone:
            reasons.append("the cause-cleared evidence rests on upstream dependencies no longer declared ("
                           + ", ".join(f"{d.dag_id}.{d.task_id}" if d.task_id else d.dag_id for d in gone)
                           + "); diagnose again")
    return reasons


def _new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:16]}"


class ApprovalService:
    def __init__(self, store: HealingStore, audit: AuditLog, settings: Settings,
                 clock: Callable[[], datetime] = utcnow, write_access: WriteAccess | None = None,
                 grants: Callable[[str], PrincipalGrants] | None = None) -> None:
        self._store = store
        self._grants = grants or (lambda principal_id: PrincipalGrants())  # SPEC L5: who created / gave APPROVER
        self.write_access = write_access  # SPEC B5: the plan's own connection's write access (LIVE)
        self._audit = audit
        self._settings = settings
        self._clock = clock
        self._life = Lifecycle(store, audit)

    # ------------------------------------------------------------------ helpers

    def _plan(self, remediation_id: str) -> RemediationPlan:
        return self._store.get_plan(remediation_id)

    def _registration(self, plan: RemediationPlan) -> PipelineRegistration:
        """Approvers, authority and required approvals come from the diagnosis-time AND the current registration
        (both must list the approver), the same rule policy (L6) and live re-validation (L7) apply."""
        return self._store.effective_registration(self._store.get_incident(plan.incident_id))

    def required(self, plan: RemediationPlan) -> int:
        registration = self._registration(plan)
        derived = compute_risk_level(registration.environment, plan.recovery_scope) if plan.recovery_scope else plan.risk_level
        return max(required_approvals(plan.risk_level, self._settings.high_risk_approvals),
                   required_approvals(derived, self._settings.high_risk_approvals))

    def _require_human(self, principal: Principal | None, plan: RemediationPlan, action: str) -> Principal:
        if principal is None:
            self._life.record(plan.incident_id, AuditEventType.AUTH_FAILURE,
                              {"action": action, "reason": "unauthenticated"}, remediation_id=plan.remediation_id)
            raise UnauthenticatedError(f"{action} requires an authenticated principal")
        if principal.principal_type is not PrincipalType.HUMAN:
            self._life.record(plan.incident_id, AuditEventType.AUTH_FAILURE,
                              {"action": action, "principal_id": principal.principal_id,
                               "reason": "SERVICE principals can never approve, reject or edit plans"},
                              remediation_id=plan.remediation_id)
            raise ForbiddenError(f"SERVICE principal {principal.principal_id} cannot {action}")
        return principal

    def approval_refusal(self, principal: Principal, plan: RemediationPlan) -> str | None:
        """Why ``principal`` may not approve ``plan`` (SPEC L5), or None. The same rule policy (L6) and the live
        re-check (L7) apply: a HUMAN holding APPROVER, listed at diagnosis and now. Never ADMIN alone."""
        if principal.principal_type is not PrincipalType.HUMAN:
            return f"SERVICE principal {principal.principal_id} can never approve"
        registration = self._registration(plan)
        if principal.has_role(Role.APPROVER) and principal.principal_id in registration.approver_ids:
            return None
        current = self._store.current_registration(registration.pipeline_id)
        if (principal.has_role(Role.APPROVER) and current is not None
                and principal.principal_id in current.approver_ids):
            return ADDED_AFTER_DIAGNOSIS
        if principal.has_role(Role.ADMIN):
            return f"{principal.principal_id}: {ADMIN_IS_NOT_APPROVAL}"
        if not principal.has_role(Role.APPROVER):
            return f"{principal.principal_id} lacks the APPROVER role"
        return f"{principal.principal_id} is not an approver for pipeline {registration.pipeline_id}"

    def _require_approver(self, principal: Principal | None, plan: RemediationPlan, action: str) -> Principal:
        human = self._require_human(principal, plan, action)
        registration = self._registration(plan)
        if not registration.approver_ids:  # the plain reason first, for everyone (ADMINs too, SPEC L5)
            raise PlanStateError(f"pipeline {registration.pipeline_id} lists no approvers; an ADMIN must add at least "
                                 "one on Register Pipeline before any plan can be approved")
        refusal = self.approval_refusal(human, plan)
        if refusal is not None:
            self._life.record(plan.incident_id, AuditEventType.AUTH_FAILURE,
                              {"action": action, "principal_id": human.principal_id, "reason": refusal},
                              remediation_id=plan.remediation_id)
            raise ForbiddenError(refusal)
        return human

    def reject_refusal(self, principal: Principal | None, plan: RemediationPlan) -> str | None:
        """Why ``principal`` may not reject or stop ``plan``, or None: the rule _require_rejecter applies, read-only
        (nothing is recorded). For display; the reject endpoint decides."""
        if principal is None or principal.principal_type is not PrincipalType.HUMAN:
            return "only a HUMAN may reject a plan"
        diagnosed = self._registration(plan)
        current = self._store.current_registration(diagnosed.pipeline_id)
        listed = set(diagnosed.approver_ids) | set(current.approver_ids if current is not None else [])
        if principal.has_role(Role.ADMIN) or (principal.has_role(Role.APPROVER) and principal.principal_id in listed):
            return None
        return f"{principal.principal_id} is not an approver for pipeline {diagnosed.pipeline_id}"

    def _require_rejecter(self, principal: Principal | None, plan: RemediationPlan, action: str) -> tuple[Principal, Role]:
        """Stopping a plan is always allowed (SPEC L5): to an ADMIN, and to a HUMAN APPROVER listed in the
        registration at diagnosis or the one saved now. Never refused because a registration lists no approvers."""
        human = self._require_human(principal, plan, action)
        diagnosed = self._registration(plan)
        current = self._store.current_registration(diagnosed.pipeline_id)
        listed = set(diagnosed.approver_ids) | set(current.approver_ids if current is not None else [])
        if human.has_role(Role.APPROVER) and human.principal_id in listed:
            return human, Role.APPROVER  # the role the decision was taken under
        if human.has_role(Role.ADMIN):
            return human, Role.ADMIN
        refusal = (f"{human.principal_id} lacks the APPROVER role" if not human.has_role(Role.APPROVER) else
                   f"{human.principal_id} is not an approver for pipeline {diagnosed.pipeline_id}")
        self._life.record(plan.incident_id, AuditEventType.AUTH_FAILURE,
                          {"action": action, "principal_id": human.principal_id, "reason": refusal},
                          remediation_id=plan.remediation_id)
        raise ForbiddenError(refusal)

    @staticmethod
    def _authority(principal: Principal, registration: PipelineRegistration) -> Role:
        """The role a decision was taken under: APPROVER for a listed approver; ADMIN only for an ADMIN's reject."""
        if principal.has_role(Role.APPROVER) and principal.principal_id in registration.approver_ids:
            return Role.APPROVER
        return Role.ADMIN

    def _scrub_body(self, body: Mapping[str, Any], plan: RemediationPlan, principal: Principal | None) -> dict[str, Any]:
        ignored = IDENTITY_FIELDS | SERVER_BOUND_FIELDS
        claimed = sorted(k for k in body if k.lower() in ignored)
        if claimed:
            reason = ("identity supplied in request body was ignored" if any(k.lower() in IDENTITY_FIELDS for k in claimed)
                      else "server-recorded approval fields supplied in request body were ignored")
            self._life.record(plan.incident_id, AuditEventType.SUSPICIOUS_REQUEST,
                              {"reason": reason, "fields": claimed,
                               "authenticated_principal": principal.principal_id if principal else None},
                              remediation_id=plan.remediation_id)
        return {k: v for k, v in body.items() if k.lower() not in ignored}

    def _expire(self, plan: RemediationPlan, reason: str) -> RemediationPlan:
        expired = revalidated(plan, approval_status=ApprovalStatus.EXPIRED)
        if not self._store.save_plan_if_unexecuted(expired):
            return self._plan(plan.remediation_id)  # moved on meanwhile (A-04): leave it as it is
        self._life.record(plan.incident_id, AuditEventType.APPROVAL_EXPIRED, {"reason": reason,
                          "expires_at": plan.expires_at.isoformat()}, remediation_id=plan.remediation_id)
        self._life.move_if_legal(plan.incident_id, IncidentState.EXPIRED, reason=reason,
                                 remediation_id=plan.remediation_id)
        return expired

    def _save_open(self, plan: RemediationPlan, action: str, *, expected_version: int | None = None) -> None:
        """Persist a decision only if the stored plan is still open and unexecuted. A plan queued, dispatched,
        blocked or revised by another caller meanwhile is never overwritten by a stale copy (A-04)."""
        if not self._store.save_plan_if_unexecuted(plan, expected_version=expected_version):
            raise PlanStateError(f"cannot {action}: the plan changed or started executing meanwhile; reload it")

    @staticmethod
    def _require_open(plan: RemediationPlan, action: str) -> None:
        if plan.remediation_class is not RemediationClass.AUTOMATABLE:
            raise PlanStateError(f"cannot {action}: plan is {plan.remediation_class.value} (not executable)")
        if plan.execution_status is not ExecutionStatus.NOT_EXECUTED:
            raise PlanStateError(f"cannot {action}: execution status is {plan.execution_status.value}")
        if plan.approval_status not in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED):
            raise PlanStateError(f"cannot {action}: plan is {plan.approval_status.value}")

    def valid_approvals(self, plan: RemediationPlan, now: datetime | None = None) -> list[ApprovalRecord]:
        """APPROVED, unconsumed, unexpired records bound to this exact version and recomputed hash, taken under
        APPROVER (a record of the former ADMIN break-glass rule never counts), counted as distinct people (L5)."""
        return countable(self._eligible(plan, now), self._grants)

    def uncounted_approvals(self, plan: RemediationPlan, now: datetime | None = None) -> list[dict[str, str]]:
        """Display only (SPEC L5): eligible approvals that do not count as distinct people, each with why."""
        return not_counted(self._eligible(plan, now), self._grants)

    def _eligible(self, plan: RemediationPlan, now: datetime | None) -> list[ApprovalRecord]:
        now = now or self._clock()
        current_hash = compute_plan_hash(plan)
        seen: set[str] = set()
        out: list[ApprovalRecord] = []
        for record in self._store.approvals_for(plan.remediation_id):
            if (record.decision is ApprovalDecision.APPROVED and record.role is Role.APPROVER
                    and record.plan_version == plan.plan_version and record.plan_hash == current_hash
                    and not record.consumed and not record.is_expired(now) and record.decided_by not in seen):
                seen.add(record.decided_by)
                out.append(record)
        return out

    def _recorded_by(self, plan: RemediationPlan, principal_id: str, now: datetime) -> bool:
        current_hash = compute_plan_hash(plan)
        return any(r.decided_by == principal_id and r.decision is ApprovalDecision.APPROVED
                   and r.plan_version == plan.plan_version and r.plan_hash == current_hash and not r.consumed
                   and not r.is_expired(now) for r in self._store.approvals_for(plan.remediation_id))

    # ------------------------------------------------------------------ operations

    def request_approval(self, remediation_id: str) -> RemediationPlan:
        plan = self._plan(remediation_id)
        self._require_open(plan, "request approval")
        self._life.record(plan.incident_id, AuditEventType.APPROVAL_REQUESTED,
                          {"plan_version": plan.plan_version, "plan_hash": compute_plan_hash(plan),
                           "risk_level": plan.risk_level.value, "required_approvals": self.required(plan),
                           "expires_at": plan.expires_at.isoformat(),
                           "conditions": [c.condition_id for c in plan.conditions]},
                          remediation_id=plan.remediation_id)
        self._life.move(plan.incident_id, IncidentState.AWAITING_APPROVAL, reason="approval requested",
                        remediation_id=plan.remediation_id)
        return plan

    def approve(self, remediation_id: str, principal: Principal | None, body: Mapping[str, Any]) -> ApprovalOutcome:
        plan = self._plan(remediation_id)
        clean = self._scrub_body(body, plan, principal)
        approver = self._require_approver(principal, plan, "approve")
        registration = self._registration(plan)
        if not registration.approver_ids:
            raise PlanStateError(f"pipeline {registration.pipeline_id} lists no approvers; an ADMIN must add at least "
                                 "one on Register Pipeline before any plan can be approved")
        # SPEC L5 / I22: never collect an approval (or ask for more) for a plan policy would block. Nothing is recorded.
        blocked = blocking_reasons(self._settings, self._store, self._store.get_incident(plan.incident_id), plan,
                                   self.write_access)
        if blocked:
            raise PlanStateError("this plan cannot be approved now: " + "; ".join(blocked))
        try:
            request = ApprovalRequest.model_validate(clean)
        except ValidationError as exc:
            raise ApprovalError(f"invalid approval request: {exc.errors()[0]['msg']}") from exc
        self._require_open(plan, "approve")
        now = self._clock()
        if now >= plan.expires_at:
            self._expire(plan, "approval attempted after the plan expired")
            raise PlanExpiredError("the plan has expired; a new plan and approval are required")

        server_hash = compute_plan_hash(plan)
        if request.plan_version != plan.plan_version or request.displayed_plan_hash != server_hash:
            raise StaleViewError(f"stale view: current plan is version {plan.plan_version} with hash "
                                 f"{server_hash[:12]}..; reload and review the current plan")
        required_ids = {c.condition_id for c in plan.conditions}
        acknowledged = set(request.conditions_acknowledged)
        if acknowledged - required_ids:
            raise ApprovalError(f"unknown conditions acknowledged: {sorted(acknowledged - required_ids)}")
        if required_ids - acknowledged:
            raise ApprovalError(f"every condition must be acknowledged; missing {sorted(required_ids - acknowledged)}")
        if self._recorded_by(plan, approver.principal_id, now):
            raise PlanStateError(f"{approver.principal_id} already approved this plan version")
        # SPEC B5 (LIVE): bound to the connection's write access as it is now; refused (nothing recorded) otherwise
        incident = self._store.get_incident(plan.incident_id)
        current = self._store.current_registration(incident.event.pipeline_id)
        binding, problems = live_credential_problems(
            self._settings, self.write_access, diagnosis_connection=registration.connection_id,
            current_connection=current.connection_id if current is not None else None,
            approvals=self.valid_approvals(plan, now), probe=True)
        if problems:
            raise PlanStateError("this plan cannot be approved now: " + "; ".join(problems))

        record = ApprovalRecord(
            approval_id=_new_id("apr"), remediation_id=plan.remediation_id, plan_version=plan.plan_version,
            plan_hash=server_hash, decision=ApprovalDecision.APPROVED, decided_by=approver.principal_id,
            principal_type=PrincipalType.HUMAN, role=self._authority(approver, registration),
            decided_at=now, conditions_acknowledged=sorted(acknowledged), comment=request.comment,
            expires_at=plan.expires_at,
            connection_id=binding.connection_id if binding else None,
            credential_version=binding.credential_version if binding else None,
            credential_fingerprint=binding.fingerprint if binding else None)
        self._store.add_approval(record)

        valid = self.valid_approvals(plan, now)
        required = self.required(plan)
        complete = len(valid) >= required
        payload = {"approval_id": record.approval_id, "plan_version": plan.plan_version, "plan_hash": server_hash,
                   "approvals": len(valid), "required": required,
                   "conditions_acknowledged": record.conditions_acknowledged}
        if binding is not None:  # the connection and credential version, never the fingerprint (SPEC B4)
            payload.update(connection_id=binding.connection_id, credential_version=binding.credential_version)
        if not complete:
            self._life.record(plan.incident_id, AuditEventType.APPROVAL_RECORDED, payload,
                              actor=approver.audit_actor, remediation_id=plan.remediation_id)
            return ApprovalOutcome(plan=plan, record=record, complete=False, approvals=len(valid), required=required)

        approved = revalidated(plan, approval_status=ApprovalStatus.APPROVED,
                               approved_by=[r.decided_by for r in valid], approved_at=now)
        self._save_open(approved, "approve")
        self._life.record(plan.incident_id, AuditEventType.APPROVAL_GRANTED, payload, actor=approver.audit_actor,
                          remediation_id=plan.remediation_id)
        self._life.move(plan.incident_id, IncidentState.APPROVED, actor=approver.audit_actor,
                        reason=f"approved by {', '.join(approved.approved_by)}", remediation_id=plan.remediation_id)
        return ApprovalOutcome(plan=approved, record=record, complete=True, approvals=len(valid), required=required)

    def reject(self, remediation_id: str, principal: Principal | None, reason: str,
               body: Mapping[str, Any] | None = None) -> RemediationPlan:
        plan = self._plan(remediation_id)
        self._scrub_body(body or {}, plan, principal)
        approver, authority = self._require_rejecter(principal, plan, "reject")
        if not reason or not reason.strip():
            raise ApprovalError("a rejection reason is required")
        self._require_open(plan, "reject")
        now = self._clock()
        self._store.add_approval(ApprovalRecord(
            approval_id=_new_id("apr"), remediation_id=plan.remediation_id, plan_version=plan.plan_version,
            plan_hash=compute_plan_hash(plan), decision=ApprovalDecision.REJECTED, decided_by=approver.principal_id,
            role=authority, decided_at=now,
            comment=reason.strip()[:_MAX_TEXT], expires_at=plan.expires_at))
        rejected = revalidated(plan, approval_status=ApprovalStatus.REJECTED, rejected_by=approver.principal_id,
                               rejected_at=now, rejection_reason=reason.strip()[:_MAX_TEXT])
        self._save_open(rejected, "reject")
        self._life.record(plan.incident_id, AuditEventType.APPROVAL_REJECTED, {"reason": rejected.rejection_reason},
                          actor=approver.audit_actor, remediation_id=plan.remediation_id)
        self._life.move(plan.incident_id, IncidentState.REJECTED, actor=approver.audit_actor,
                        reason=rejected.rejection_reason or "", remediation_id=plan.remediation_id)
        return rejected

    def cancel(self, remediation_id: str, principal: Principal | None, reason: str) -> RemediationPlan:
        plan = self._plan(remediation_id)
        human = self._require_human(principal, plan, "cancel")
        if not human.roles & {Role.ENGINEER, Role.APPROVER, Role.ADMIN}:
            raise ForbiddenError(f"{human.principal_id} cannot cancel plans")
        if not reason or not reason.strip():
            raise ApprovalError("a cancellation reason is required")
        self._require_open(plan, "cancel")
        cancelled = revalidated(plan, approval_status=ApprovalStatus.CANCELLED,
                                block_reason=f"cancelled: {reason.strip()[:_MAX_TEXT]}")
        self._save_open(cancelled, "cancel")
        self._life.record(plan.incident_id, AuditEventType.APPROVAL_CANCELLED, {"reason": reason.strip()[:_MAX_TEXT]},
                          actor=human.audit_actor, remediation_id=plan.remediation_id)
        self._life.move(plan.incident_id, IncidentState.CANCELLED, actor=human.audit_actor, reason=reason.strip(),
                        remediation_id=plan.remediation_id)
        return cancelled

    def expire_due(self) -> list[str]:
        """Sweep: mark open plans past their expiry EXPIRED. Execution re-checks expiry regardless."""
        now = self._clock()
        expired = []
        for plan in self._store.all_plans():
            if (plan.remediation_class is RemediationClass.AUTOMATABLE
                    and plan.execution_status is ExecutionStatus.NOT_EXECUTED
                    and plan.approval_status in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED)
                    and now >= plan.expires_at):
                self._expire(plan, "approval window elapsed")
                expired.append(plan.remediation_id)
        return expired

    def revise(self, remediation_id: str, principal: Principal | None, changes: Mapping[str, Any]) -> RemediationPlan:
        """Edit a plan (I5): new version and hash, every prior approval void, fresh approval needed."""
        plan = self._plan(remediation_id)
        human = self._require_human(principal, plan, "edit")
        if not human.roles & {Role.ENGINEER, Role.ADMIN}:
            raise ForbiddenError(f"{human.principal_id} cannot edit plans")
        forbidden = set(changes) - EDITABLE_FIELDS
        if forbidden:
            raise ApprovalError(f"fields {sorted(forbidden)} are computed deterministically and cannot be edited")
        self._require_open(plan, "edit")
        changes = dict(changes)
        if "conditions" in changes:
            # Conditions generated by code from the cause-cleared evidence (SPEC L1/L10) cannot be supplied, rewritten
            # or removed by an edit; they are carried over unchanged.
            submitted = [c if isinstance(c, PlanCondition) else PlanCondition.model_validate(c)
                         for c in changes["conditions"]]
            if any(c.source_rule in CODE_CONDITION_RULES for c in submitted):
                raise ApprovalError("conditions from SPEC L1/L10 are generated by code and cannot be edited")
            changes["conditions"] = submitted + [c for c in plan.conditions if c.source_rule in CODE_CONDITION_RULES]
        voided = [r.approval_id for r in self._store.approvals_for(remediation_id)
                  if r.decision is ApprovalDecision.APPROVED and r.plan_version == plan.plan_version]
        revised = revise_plan(plan, **changes,
                              expires_at=self._clock() + timedelta(minutes=self._settings.approval_ttl_minutes))
        self._save_open(revised, "edit", expected_version=plan.plan_version)
        self._life.record(plan.incident_id, AuditEventType.PLAN_REVISED,
                          {"from_version": plan.plan_version, "to_version": revised.plan_version,
                           "old_hash": compute_plan_hash(plan), "new_hash": compute_plan_hash(revised),
                           "fields": sorted(changes)}, actor=human.audit_actor, remediation_id=plan.remediation_id)
        self._life.record(plan.incident_id, AuditEventType.APPROVAL_VOIDED,
                          {"voided_approval_ids": voided, "reason": "plan edited"}, actor=human.audit_actor,
                          remediation_id=plan.remediation_id)
        self._life.move(plan.incident_id, IncidentState.PLAN_PROPOSED, actor=human.audit_actor,
                        reason=f"plan edited to version {revised.plan_version}; approvals void",
                        remediation_id=plan.remediation_id)
        return self.request_approval(remediation_id)

    def regenerate_conditions(self, remediation_id: str, conditions: list[PlanCondition], reason: str) -> RemediationPlan:
        """SYSTEM revision of an unexecuted plan whose code-generated conditions are out of date (SPEC C9, L1, L10).
        Same effect as an edit (I5): a new version and hash, every prior approval void, fresh approval needed. Only
        the conditions change; nothing executable can."""
        plan = self._plan(remediation_id)
        self._require_open(plan, "regenerate")
        voided = [r.approval_id for r in self._store.approvals_for(remediation_id)
                  if r.decision is ApprovalDecision.APPROVED and r.plan_version == plan.plan_version]
        revised = revise_plan(plan, conditions=conditions,
                              expires_at=self._clock() + timedelta(minutes=self._settings.approval_ttl_minutes))
        self._save_open(revised, "regenerate", expected_version=plan.plan_version)
        self._life.record(plan.incident_id, AuditEventType.PLAN_REVISED,
                          {"from_version": plan.plan_version, "to_version": revised.plan_version,
                           "old_hash": compute_plan_hash(plan), "new_hash": compute_plan_hash(revised),
                           "fields": ["conditions"], "reason": reason,
                           "changes": condition_changes(plan.conditions, revised.conditions)},
                          remediation_id=plan.remediation_id)
        self._life.record(plan.incident_id, AuditEventType.APPROVAL_VOIDED,
                          {"voided_approval_ids": voided, "reason": "conditions regenerated"},
                          remediation_id=plan.remediation_id)
        self._life.move(plan.incident_id, IncidentState.PLAN_PROPOSED,
                        reason=f"conditions regenerated in version {revised.plan_version}; approvals void",
                        remediation_id=plan.remediation_id)
        return self.request_approval(remediation_id)
