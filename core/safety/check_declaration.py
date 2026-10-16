"""Declared check tasks (SPEC L9a): the owner declares that a task of the same DAG checks the data written by named
covered tasks, writes nothing, and fails when the check fails.

Used only at verification (a passing check after the dispatch deepens it to STATE_AND_DATA_CHECKS; a failing one is
RECOVERY_FAILED) and at diagnosis (a failed declared check steers to DATA_QUALITY and is never automatable). It is never
evidence of correctness, never part of a plan or its hash, and it never makes anything executable.

Everything here is data and pure functions, decided with the caller's (injected) clock. The declarer and the time come
from the authenticated principal and the server clock, set by the service in api/; nothing here reads a request.
"""

import hashlib
import json
from collections.abc import Iterable, Mapping
from datetime import datetime, timedelta

from pydantic import BaseModel, Field, model_validator

from core.models.base import PIPELINE_ID_PATTERN, TASK_ID_PATTERN, StrictModel
from core.models.enums import WriteMode
from core.models.policy import TaskExecutionPolicy
from core.safety.declaration import DeclarationError, policy_digest

# task_id -> the task ids directly upstream of it, as the orchestrator reports the DAG's own graph
TaskGraph = Mapping[str, Iterable[str]]


class CheckTaskDeclaration(StrictModel):
    pipeline_id: str = Field(pattern=PIPELINE_ID_PATTERN)
    task_id: str = Field(pattern=TASK_ID_PATTERN)
    covered_task_ids: list[str] = Field(min_length=1)
    declared_by: str = Field(min_length=1)
    declared_at: datetime
    reconfirmed_at: datetime | None = None
    reconfirmed_by: str | None = None
    revoked_at: datetime | None = None
    revoked_by: str | None = None
    revoke_reason: str | None = None
    policy_digest: str = Field(min_length=1)
    checks_covered_data: bool
    writes_nothing: bool
    fails_when_check_fails: bool

    @model_validator(mode="after")
    def _every_statement_is_yes(self) -> "CheckTaskDeclaration":
        if not (self.checks_covered_data is True and self.writes_nothing is True
                and self.fails_when_check_fails is True):
            raise DeclarationError("a check-task declaration needs an explicit yes to every statement (it checks the "
                                   "covered tasks' data, writes nothing, and fails when the check fails); \"don't "
                                   "know\" is not a declaration")
        if self.task_id in self.covered_task_ids:
            raise DeclarationError("a check task cannot cover itself")
        return self

    @property
    def valid_from(self) -> datetime:
        return self.reconfirmed_at or self.declared_at

    def expires_at(self, ttl_days: int) -> datetime:
        return self.valid_from + timedelta(days=ttl_days)

    @property
    def declaration_id(self) -> str:
        """Identifies exactly this declaration as stored (a re-confirm or revoke gives a new id), so a verification
        records which declaration it used."""
        canonical = json.dumps(self.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
        return "chk-" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


class CheckValidity(BaseModel):
    """Whether a check-task declaration counts right now, and why."""

    valid: bool
    reason: str
    declaration: CheckTaskDeclaration | None = None
    expires_at: datetime | None = None


def check_task_refusal(policy: TaskExecutionPolicy | None) -> str | None:
    """Why this task's policy cannot be a check task, or None if it can (SPEC L9a: write_mode none)."""
    if policy is None:
        return "the task has no registered execution policy"
    if policy.write_mode is not WriteMode.NONE:
        return (f"write mode {policy.write_mode.value} cannot be a check task; a check task's policy must say it "
                "writes nothing (write mode none)")
    return None


def _ancestors(task_id: str, graph: TaskGraph) -> set[str]:
    seen: set[str] = set()
    stack = list(graph.get(task_id, ()))
    while stack:
        parent = stack.pop()
        if parent not in seen:
            seen.add(parent)
            stack.extend(graph.get(parent, ()))
    return seen


def graph_refusal(task_id: str, covered: Iterable[str], graph: TaskGraph | None) -> str | None:
    """Why the DAG's own graph does not allow this check task to cover these tasks, or None if it does."""
    if graph is None:
        return "the DAG's task graph could not be read"
    if task_id not in graph:
        return f"task {task_id} is not in the DAG"
    upstream = _ancestors(task_id, graph)
    missing = [t for t in covered if t not in upstream]
    if missing:
        return f"covered task(s) {', '.join(missing)} are not upstream of {task_id} in the DAG's own graph"
    return None


def _day(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%d")


def check_check_declaration(declaration: CheckTaskDeclaration | None, policy: TaskExecutionPolicy | None,
                            graph: TaskGraph | None, *, now: datetime, ttl_days: int,
                            graph_required: bool = True) -> CheckValidity:
    """SPEC L9a validity, decided with the caller's clock. Anything that fails counts as absent. Only the Pipelines
    view passes graph_required=False (it lists many pipelines and does not read each DAG's graph); verification and
    diagnosis always check the graph."""
    if declaration is None:
        return CheckValidity(valid=False, reason="no declared check task")
    expires = declaration.expires_at(ttl_days)

    def absent(reason: str) -> CheckValidity:
        return CheckValidity(valid=False, reason=f"declaration does not count: {reason}", declaration=declaration,
                             expires_at=expires)

    if declaration.revoked_at is not None:
        return absent(f"revoked by {declaration.revoked_by or 'unknown'} on {_day(declaration.revoked_at)}")
    if declaration.valid_from > now:
        return absent("it is dated after the current time (the clock moved backwards or was restarted)")
    if now >= expires:
        return absent(f"expired on {expires.isoformat()}")
    refusal = check_task_refusal(policy)
    if refusal is not None:
        return absent(refusal)
    if declaration.policy_digest != policy_digest(policy):
        return absent("the check task's safety-relevant policy fields changed since it was declared")
    if graph_required:
        refusal = graph_refusal(declaration.task_id, declaration.covered_task_ids, graph)
        if refusal is not None:
            return absent(refusal)
    return CheckValidity(valid=True, reason=f"valid check-task declaration by {declaration.declared_by}",
                         declaration=declaration, expires_at=expires)


def declarer_and_day(declaration: CheckTaskDeclaration) -> tuple[str, str]:
    return declaration.reconfirmed_by or declaration.declared_by, _day(declaration.valid_from)


def declared_check_line(declaration: CheckTaskDeclaration) -> str:
    """The report line for a failed declared check, generated from the declaration alone (Part H)."""
    who, day = declarer_and_day(declaration)
    return (f"a declared check task failed: {declaration.task_id}, covering "
            f"{', '.join(declaration.covered_task_ids)} (declared by {who} on {day})")


def check_declaration_view(declaration: CheckTaskDeclaration, policy: TaskExecutionPolicy | None, *, now: datetime,
                           ttl_days: int) -> dict[str, object]:
    """What the Pipelines page shows: covered tasks, declarer, dates and validity (the DAG graph is checked when the
    declaration is used, not here)."""
    check = check_check_declaration(declaration, policy, None, now=now, ttl_days=ttl_days, graph_required=False)
    return {"task_id": declaration.task_id, "covered_task_ids": list(declaration.covered_task_ids),
            "declared_by": declaration.declared_by, "declared_at": declaration.declared_at.isoformat(),
            "reconfirmed_by": declaration.reconfirmed_by,
            "reconfirmed_at": declaration.reconfirmed_at.isoformat() if declaration.reconfirmed_at else None,
            "expires_at": declaration.expires_at(ttl_days).isoformat(), "valid": check.valid, "reason": check.reason,
            "revoked_at": declaration.revoked_at.isoformat() if declaration.revoked_at else None,
            "revoked_by": declaration.revoked_by, "revoke_reason": declaration.revoke_reason}
