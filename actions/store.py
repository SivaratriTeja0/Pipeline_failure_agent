"""Persistence for the healing boundary: incidents, plans, approvals, executions, kill switch.

``HealingStore`` is the contract; ``InMemoryHealingStore`` implements it with a lock so every
check-then-write is atomic. Phase 5 provides a database-backed store with the same contract
(compare-and-set becomes a conditional UPDATE).

Write-ahead (L8): ``write_ahead`` atomically moves a plan NOT_EXECUTED -> QUEUED, stamps the
action_execution_id and idempotency key, and consumes the approvals, before any HTTP call. A
second caller cannot pass the compare-and-set, so a plan executes at most once (I6).
"""

from abc import ABC, abstractmethod
from datetime import datetime, timedelta
from threading import RLock
from typing import Any

from pydantic import BaseModel, Field

from core.models.enums import ExecutionMode, ExecutionStatus, IncidentState
from core.models.events import PipelineFailureEvent
from core.models.evidence import EvidenceItem
from core.models.pipeline import PipelineRegistration, strictest_registration
from core.models.remediation import ApprovalRecord, RemediationPlan, compute_plan_hash
from core.safety.check_declaration import CheckTaskDeclaration
from core.safety.declaration import IdempotencyDeclaration
from core.taxonomy.categories import FailureCategory


class StoreError(RuntimeError):
    """The store could not be read or written. Callers in the healing path fail closed."""


class IncidentRecord(BaseModel):
    incident_id: str
    event: PipelineFailureEvent
    registration: PipelineRegistration
    state: IncidentState
    investigation_cycle: int = 1
    category: FailureCategory | None = None
    plan_ids: list[str] = Field(default_factory=list)
    failed_signatures: list[str] = Field(default_factory=list)
    evidence: list[EvidenceItem] = Field(default_factory=list)
    # Human fix attestations (user-provided evidence, MEDIUM; never proof), kept for later re-checks.
    attestations: list[EvidenceItem] = Field(default_factory=list)
    # Re-triage of the same failed run (SPEC Part N): links between an incident and the one it replaced.
    supersedes: str | None = None
    superseded_by: str | None = None


class ExecutionRecord(BaseModel):
    """One write-ahead execution (DRY_RUN or LIVE). Used for cycle and rate limits."""

    action_execution_id: str
    remediation_id: str
    incident_id: str
    dag_id: str
    idempotency_key: str
    execution_mode: ExecutionMode
    queued_at: datetime


_READ_NOW = object()  # effective_registration reads the current registration itself


class HealingStore(ABC):
    # ---------------------------------------------------------------- incidents
    @abstractmethod
    def save_incident(self, record: IncidentRecord) -> None:
        """Save the incident. Evidence is append-only per evidence id: the first stored version is kept."""

    @abstractmethod
    def get_incident(self, incident_id: str) -> IncidentRecord: ...

    @abstractmethod
    def set_incident_state(self, incident_id: str, state: IncidentState) -> None: ...

    # ---------------------------------------------------------------- plans
    @abstractmethod
    def save_plan(self, plan: RemediationPlan) -> None: ...

    @abstractmethod
    def save_plan_if_unexecuted(self, plan: RemediationPlan, *, expected_version: int | None = None) -> bool:
        """Conditional save: applies only while the persisted plan is still NOT_EXECUTED, has no
        action_execution_id and is ``expected_version`` (default: ``plan.plan_version``). Returns False
        (nothing written) otherwise, so a stale copy can never overwrite a plan that was queued, dispatched,
        blocked or revised meanwhile, by this or another process."""

    @abstractmethod
    def get_plan(self, remediation_id: str) -> RemediationPlan: ...

    @abstractmethod
    def plans_with_status(self, statuses: set[ExecutionStatus]) -> list[RemediationPlan]: ...

    @abstractmethod
    def all_plans(self) -> list[RemediationPlan]: ...

    # ---------------------------------------------------------------- approvals (append-only)
    @abstractmethod
    def add_approval(self, record: ApprovalRecord) -> None: ...

    @abstractmethod
    def approvals_for(self, remediation_id: str) -> list[ApprovalRecord]: ...

    # ---------------------------------------------------------------- execution
    @abstractmethod
    def write_ahead(
        self,
        remediation_id: str,
        *,
        expected_hash: str,
        approval_ids: list[str],
        action_execution_id: str,
        idempotency_key: str,
        now: datetime,
    ) -> RemediationPlan | None:
        """Atomic compare-and-set NOT_EXECUTED -> QUEUED. Returns None if it does not apply."""

    @abstractmethod
    def executions(self) -> list[ExecutionRecord]: ...

    # ---------------------------------------------------------------- kill switch
    @abstractmethod
    def set_halted(self, halted: bool) -> None: ...

    @abstractmethod
    def is_halted(self) -> bool: ...

    # ---------------------------------------------------------------- per-connection LLM consent (SPEC B3)
    @abstractmethod
    def set_llm_consent(self, connection_id: str, consent: bool) -> None: ...

    @abstractmethod
    def llm_consent(self, connection_id: str) -> bool:
        """False unless a HUMAN ADMIN turned it on (off by default)."""

    # ---------------------------------------------------------------- owner idempotency declarations (SPEC F1)
    @abstractmethod
    def get_declaration(self, pipeline_id: str, task_id: str) -> IdempotencyDeclaration | None: ...

    @abstractmethod
    def save_declaration(self, declaration: IdempotencyDeclaration) -> None: ...

    @abstractmethod
    def declarations_for(self, pipeline_id: str) -> list[IdempotencyDeclaration]: ...

    # ---------------------------------------------------------------- declared check tasks (SPEC L9a)
    @abstractmethod
    def get_check_declaration(self, pipeline_id: str, task_id: str) -> CheckTaskDeclaration | None: ...

    @abstractmethod
    def save_check_declaration(self, declaration: CheckTaskDeclaration) -> None: ...

    @abstractmethod
    def check_declarations_for(self, pipeline_id: str) -> list[CheckTaskDeclaration]: ...

    # ---------------------------------------------------------------- pipeline registrations (current)
    @abstractmethod
    def save_registration(self, registration: PipelineRegistration) -> None:
        """Save the pipeline's current registration (the API saves it through the repository; same table)."""

    @abstractmethod
    def current_registration(self, pipeline_id: str) -> PipelineRegistration | None:
        """The pipeline's registration as saved now; None when it is not registered."""

    def effective_registration(self, incident: IncidentRecord,
                               current: "PipelineRegistration | None | object" = _READ_NOW) -> PipelineRegistration:
        """What approval, policy and live re-validation rely on: the diagnosis-time registration AND the current one
        must both allow it. Never the diagnosis-time copy alone (a switch turned off later must stop the plan).
        ``current``: the current registration when the caller has just read it (one read per check); otherwise it
        is read here."""
        if current is _READ_NOW:
            current = self.current_registration(incident.registration.pipeline_id)
        return strictest_registration(incident.registration, current)  # type: ignore[arg-type]

    # ---------------------------------------------------------------- derived counts
    def executions_for_incident(self, incident_id: str) -> int:
        return sum(1 for e in self.executions() if e.incident_id == incident_id)

    def incident_chain(self, incident_id: str) -> list[str]:
        """The incident and every incident it supersedes, newest first (SPEC Part N, L6)."""
        chain: list[str] = []
        current: str | None = incident_id
        while current is not None and current not in chain:
            chain.append(current)
            try:
                current = self.get_incident(current).supersedes
            except StoreError:
                current = None
        return chain

    def executions_for_chain(self, incident_id: str) -> int:
        """Executions across the incident chain: MAX_HEALING_CYCLES is per chain, not per incident (SPEC L6)."""
        chain = set(self.incident_chain(incident_id))
        return sum(1 for e in self.executions() if e.incident_id in chain)

    def actions_for_dag_since(self, dag_id: str, since: datetime) -> int:
        return sum(1 for e in self.executions() if e.dag_id == dag_id and e.queued_at > since)

    def actions_for_dag_last_hour(self, dag_id: str, now: datetime) -> int:
        return self.actions_for_dag_since(dag_id, now - timedelta(hours=1))


def revalidated(plan: RemediationPlan, **updates: Any) -> RemediationPlan:
    """Apply updates and re-run validation (recomputes plan_hash and the derived ``executed``)."""
    data = plan.model_dump()
    data.update(updates)
    data.pop("plan_hash", None)
    data.pop("executed", None)
    return RemediationPlan.model_validate(data)


class InMemoryHealingStore(HealingStore):
    def __init__(self) -> None:
        self._lock = RLock()
        self._incidents: dict[str, IncidentRecord] = {}
        self._plans: dict[str, RemediationPlan] = {}
        self._plan_history: list[RemediationPlan] = []
        self._approvals: dict[str, list[ApprovalRecord]] = {}
        self._executions: list[ExecutionRecord] = []
        self._idempotency_keys: set[str] = set()
        self._halted = False
        self._llm_consent: dict[str, bool] = {}
        self._declarations: dict[tuple[str, str], IdempotencyDeclaration] = {}
        self._check_declarations: dict[tuple[str, str], CheckTaskDeclaration] = {}
        self._registrations: dict[str, PipelineRegistration] = {}

    def save_registration(self, registration: PipelineRegistration) -> None:
        with self._lock:
            self._registrations[registration.pipeline_id] = registration

    def current_registration(self, pipeline_id: str) -> PipelineRegistration | None:
        with self._lock:
            return self._registrations.get(pipeline_id)

    def save_incident(self, record: IncidentRecord) -> None:
        with self._lock:
            # Evidence is append-only per id, as in the SQL store: the first stored version of an item is kept.
            existing = self._incidents.get(record.incident_id)
            evidence = list(existing.evidence) if existing is not None else []
            known = {e.evidence_id for e in evidence}
            for item in record.evidence:
                if item.evidence_id not in known:
                    known.add(item.evidence_id)
                    evidence.append(item)
            self._incidents[record.incident_id] = record.model_copy(update={"evidence": evidence}, deep=True)

    def get_incident(self, incident_id: str) -> IncidentRecord:
        with self._lock:
            if incident_id not in self._incidents:
                raise StoreError(f"unknown incident {incident_id}")
            return self._incidents[incident_id].model_copy(deep=True)

    def set_incident_state(self, incident_id: str, state: IncidentState) -> None:
        with self._lock:
            if incident_id not in self._incidents:
                raise StoreError(f"unknown incident {incident_id}")
            self._incidents[incident_id] = self._incidents[incident_id].model_copy(update={"state": state})

    def save_plan(self, plan: RemediationPlan) -> None:
        with self._lock:
            self._plans[plan.remediation_id] = plan
            self._plan_history.append(plan)

    def save_plan_if_unexecuted(self, plan: RemediationPlan, *, expected_version: int | None = None) -> bool:
        with self._lock:
            current = self._plans.get(plan.remediation_id)
            version = plan.plan_version if expected_version is None else expected_version
            if (current is None or current.execution_status is not ExecutionStatus.NOT_EXECUTED
                    or current.action_execution_id is not None or current.plan_version != version):
                return False
            self._plans[plan.remediation_id] = plan
            self._plan_history.append(plan)
            return True

    def get_plan(self, remediation_id: str) -> RemediationPlan:
        with self._lock:
            if remediation_id not in self._plans:
                raise StoreError(f"unknown plan {remediation_id}")
            return self._plans[remediation_id]

    def plans_with_status(self, statuses: set[ExecutionStatus]) -> list[RemediationPlan]:
        with self._lock:
            return [p for p in self._plans.values() if p.execution_status in statuses]

    def all_plans(self) -> list[RemediationPlan]:
        with self._lock:
            return list(self._plans.values())

    def plan_history(self, remediation_id: str) -> list[RemediationPlan]:
        with self._lock:
            return [p for p in self._plan_history if p.remediation_id == remediation_id]

    def add_approval(self, record: ApprovalRecord) -> None:
        with self._lock:
            self._approvals.setdefault(record.remediation_id, []).append(record)

    def approvals_for(self, remediation_id: str) -> list[ApprovalRecord]:
        with self._lock:
            return list(self._approvals.get(remediation_id, []))

    def write_ahead(
        self,
        remediation_id: str,
        *,
        expected_hash: str,
        approval_ids: list[str],
        action_execution_id: str,
        idempotency_key: str,
        now: datetime,
    ) -> RemediationPlan | None:
        with self._lock:
            plan = self._plans.get(remediation_id)
            if plan is None or plan.execution_status is not ExecutionStatus.NOT_EXECUTED:
                return None
            if plan.action_execution_id is not None or idempotency_key in self._idempotency_keys:
                return None
            if compute_plan_hash(plan) != expected_hash:
                return None
            records = self._approvals.get(remediation_id, [])
            chosen = [r for r in records if r.approval_id in approval_ids]
            if len(chosen) != len(set(approval_ids)) or any(r.consumed for r in chosen):
                return None
            queued = revalidated(plan, execution_status=ExecutionStatus.QUEUED,
                                 action_execution_id=action_execution_id, idempotency_key=idempotency_key)
            self._approvals[remediation_id] = [
                r.model_copy(update={"consumed": True}) if r.approval_id in approval_ids else r for r in records]
            self._idempotency_keys.add(idempotency_key)
            self._executions.append(ExecutionRecord(
                action_execution_id=action_execution_id, remediation_id=remediation_id,
                incident_id=plan.incident_id, dag_id=plan.target.dag_id if plan.target else "",
                idempotency_key=idempotency_key, execution_mode=plan.execution_mode, queued_at=now))
            self._plans[remediation_id] = queued
            self._plan_history.append(queued)
            return queued

    def executions(self) -> list[ExecutionRecord]:
        with self._lock:
            return list(self._executions)

    def set_halted(self, halted: bool) -> None:
        with self._lock:
            self._halted = halted

    def get_declaration(self, pipeline_id: str, task_id: str) -> IdempotencyDeclaration | None:
        with self._lock:
            return self._declarations.get((pipeline_id, task_id))

    def save_declaration(self, declaration: IdempotencyDeclaration) -> None:
        with self._lock:
            self._declarations[(declaration.pipeline_id, declaration.task_id)] = declaration

    def declarations_for(self, pipeline_id: str) -> list[IdempotencyDeclaration]:
        with self._lock:
            return sorted((d for (p, _), d in self._declarations.items() if p == pipeline_id), key=lambda d: d.task_id)

    def get_check_declaration(self, pipeline_id: str, task_id: str) -> CheckTaskDeclaration | None:
        with self._lock:
            return self._check_declarations.get((pipeline_id, task_id))

    def save_check_declaration(self, declaration: CheckTaskDeclaration) -> None:
        with self._lock:
            self._check_declarations[(declaration.pipeline_id, declaration.task_id)] = declaration

    def check_declarations_for(self, pipeline_id: str) -> list[CheckTaskDeclaration]:
        with self._lock:
            return sorted((d for (p, _), d in self._check_declarations.items() if p == pipeline_id),
                          key=lambda d: d.task_id)

    def is_halted(self) -> bool:
        with self._lock:
            return self._halted

    def set_llm_consent(self, connection_id: str, consent: bool) -> None:
        with self._lock:
            self._llm_consent[connection_id] = consent

    def llm_consent(self, connection_id: str) -> bool:
        with self._lock:
            return self._llm_consent.get(connection_id, False)
