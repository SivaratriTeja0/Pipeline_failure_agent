"""Owner idempotency declaration (SPEC Part F, F1). It amends R8 only.

An owner states, for one task, that re-running it leaves the target in the same final state after a full, partial or
no write, and that it has no external side effects that must not repeat. While the declaration is valid, R8 (target
write UNKNOWN) gives SAFE_WITH_CONDITIONS instead of UNKNOWN, with the condition below. It is never evidence: it
does not change the idempotency input of any other rule, so it cannot lift UNSAFE (R1, R3, R5, R6) or the UNKNOWN of
R9 and R10, and it never yields SAFE.

Everything here is data and pure functions. Validity is decided with the caller's (injected) clock, at planning,
approval and live re-validation alike. The declarer and the time come from the authenticated principal and the
server clock, set by the service in api/; nothing here reads a request.
"""

import hashlib
import json
from datetime import datetime, timedelta

from pydantic import BaseModel, Field, model_validator

from core.models.base import PIPELINE_ID_PATTERN, TASK_ID_PATTERN, StrictModel
from core.models.enums import StateMechanism, TaskType, WriteMode
from core.models.policy import TaskExecutionPolicy
from core.models.remediation import PlanCondition

DECLARATION_SOURCE_RULE = "F1.declaration"
DECLARATION_CONDITION_PREFIX = "cond-F1-declaration"
EXPIRY_WARNING_DAYS = 14  # the Pipelines page warns this long before a declaration expires

DECLARABLE_TASK_TYPES = frozenset({TaskType.OVERWRITE, TaskType.UPSERT, TaskType.FULL_REFRESH, TaskType.SNAPSHOT})
REFUSED_WRITE_MODES = frozenset({WriteMode.APPEND, WriteMode.UNKNOWN})
# The safety-relevant policy fields (SPEC F1). A change to any of them invalidates the declaration; other fields
# (retry_behavior) do not.
DIGEST_FIELDS = ("task_type", "write_mode", "idempotent", "state_mechanism", "concurrency_behavior",
                 "duplicate_risk", "partial_write_risk")


class DeclarationError(ValueError):
    """A declaration was refused. The message is safe to show."""


class IdempotencyDeclaration(StrictModel):
    pipeline_id: str = Field(pattern=PIPELINE_ID_PATTERN)
    task_id: str = Field(pattern=TASK_ID_PATTERN)
    declared_by: str = Field(min_length=1)
    declared_at: datetime
    reconfirmed_at: datetime | None = None
    reconfirmed_by: str | None = None
    revoked_at: datetime | None = None
    revoked_by: str | None = None
    revoke_reason: str | None = None
    policy_digest: str = Field(min_length=1)
    same_final_state: bool
    no_external_side_effects: bool

    @model_validator(mode="after")
    def _both_statements_are_yes(self) -> "IdempotencyDeclaration":
        if self.same_final_state is not True or self.no_external_side_effects is not True:
            raise DeclarationError("a declaration needs an explicit yes to both statements (same final state after "
                                   "a full, partial or no write; no external side effects that must not repeat); "
                                   "\"don't know\" is not a declaration")
        return self

    @property
    def valid_from(self) -> datetime:
        return self.reconfirmed_at or self.declared_at

    def expires_at(self, ttl_days: int) -> datetime:
        return self.valid_from + timedelta(days=ttl_days)


class DeclarationCheck(BaseModel):
    """Whether a declaration counts right now, and why. ``condition`` is set only when it is valid."""

    valid: bool
    reason: str
    declaration: IdempotencyDeclaration | None = None
    expires_at: datetime | None = None
    condition: PlanCondition | None = None


def policy_digest(policy: TaskExecutionPolicy) -> str:
    fields = policy.model_dump(mode="json", include=set(DIGEST_FIELDS))
    canonical = json.dumps({k: fields[k] for k in DIGEST_FIELDS}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def refusal_reason(policy: TaskExecutionPolicy) -> str | None:
    """Why this task's policy cannot carry a declaration, or None if it can (SPEC F1)."""
    if policy.task_type not in DECLARABLE_TASK_TYPES:
        allowed = ", ".join(sorted(t.value for t in DECLARABLE_TASK_TYPES))
        return f"task type {policy.task_type.value} cannot be declared (only {allowed})"
    if policy.write_mode in REFUSED_WRITE_MODES:
        return f"write mode {policy.write_mode.value} cannot be declared"
    if policy.state_mechanism is not StateMechanism.NONE:
        return (f"a task with state mechanism {policy.state_mechanism.value} cannot be declared; the policy must "
                "declare state mechanism none")
    if policy.idempotent is not True:
        known = "unknown" if policy.idempotent is None else "false"
        return f"the task's policy says idempotent is {known}; a declaration needs idempotent true"
    return None


def _day(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%d")


def declaration_condition(declaration: IdempotencyDeclaration, *, ttl_days: int) -> PlanCondition:
    """The approver condition, generated from the declaration alone: the same declaration gives the same text."""
    declarer = declaration.reconfirmed_by or declaration.declared_by
    return PlanCondition(
        condition_id=f"{DECLARATION_CONDITION_PREFIX}:{declaration.task_id}",
        source_rule=DECLARATION_SOURCE_RULE,
        text=(f"Rerun safety rests on an owner declaration, not on evidence: {declarer} declared on "
              f"{_day(declaration.valid_from)} (valid until {_day(declaration.expires_at(ttl_days))}) that "
              f"re-running task {declaration.task_id} gives the same final state after a full, partial or no write "
              "and has no external side effects that must not repeat. The failed attempt's write state is unknown."))


def check_declaration(declaration: IdempotencyDeclaration | None, policy: TaskExecutionPolicy, *, now: datetime,
                      ttl_days: int) -> DeclarationCheck:
    """SPEC F1 validity, decided with the caller's clock. Anything that fails counts as absent."""
    if declaration is None:
        return DeclarationCheck(valid=False, reason="no owner idempotency declaration")
    expires = declaration.expires_at(ttl_days)

    def absent(reason: str) -> DeclarationCheck:
        return DeclarationCheck(valid=False, reason=f"declaration does not count: {reason}", declaration=declaration,
                                expires_at=expires)

    if declaration.revoked_at is not None:
        return absent(f"revoked by {declaration.revoked_by or 'unknown'} on {_day(declaration.revoked_at)}")
    if declaration.valid_from > now:
        return absent("it is dated after the current time (the clock moved backwards or was restarted)")
    if now >= expires:
        return absent(f"expired on {expires.isoformat()}")
    refusal = refusal_reason(policy)
    if refusal is not None:
        return absent(refusal)
    if declaration.policy_digest != policy_digest(policy):
        return absent("the task's safety-relevant policy fields changed since it was declared")
    return DeclarationCheck(valid=True, reason=f"valid owner declaration by {declaration.declared_by}",
                            declaration=declaration, expires_at=expires,
                            condition=declaration_condition(declaration, ttl_days=ttl_days))


def declaration_view(declaration: IdempotencyDeclaration, policy: TaskExecutionPolicy, *, now: datetime,
                     ttl_days: int) -> dict[str, object]:
    """What the Pipelines page shows: declarer, dates, validity and an expiry warning."""
    check = check_declaration(declaration, policy, now=now, ttl_days=ttl_days)
    expires = declaration.expires_at(ttl_days)
    return {"declared_by": declaration.declared_by, "declared_at": declaration.declared_at.isoformat(),
            "reconfirmed_by": declaration.reconfirmed_by,
            "reconfirmed_at": declaration.reconfirmed_at.isoformat() if declaration.reconfirmed_at else None,
            "expires_at": expires.isoformat(), "valid": check.valid, "reason": check.reason,
            "expires_soon": check.valid and expires - now <= timedelta(days=EXPIRY_WARNING_DAYS),
            "revoked_at": declaration.revoked_at.isoformat() if declaration.revoked_at else None,
            "revoked_by": declaration.revoked_by, "revoke_reason": declaration.revoke_reason}
