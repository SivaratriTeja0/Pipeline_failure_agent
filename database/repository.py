"""Repository: SQL implementations of the stores the healing boundary, audit log and auth layer use.

- ``SqlHealingStore`` implements ``actions.store.HealingStore``. ``write_ahead`` is a single
  transaction of conditional UPDATEs (plan NOT_EXECUTED -> QUEUED only if still NOT_EXECUTED with no
  action_execution_id; each approval consumed only if still unconsumed) plus an INSERT whose
  idempotency key is UNIQUE. If any part does not apply, the whole transaction rolls back.
- ``SqlAuditStore`` implements ``AuditStore``: append and read only.
- ``SqlPrincipalStore`` implements ``PrincipalStore``: token hashes only, never raw tokens.
- ``SqlCredentialStore`` implements ``CredentialStore``: password hashes and session-token hashes only.
- ``Repository`` holds pipelines, reports, evidence and feedback.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from pydantic import BaseModel
from sqlalchemy import create_engine, func, make_url, select, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from actions.store import ExecutionRecord, HealingStore, IncidentRecord, StoreError, revalidated
from actions.write_access import WriteCheckRecord
from core.models.audit import AuditEvent
from core.models.auth import Principal
from core.models.base import utcnow
from core.models.enums import ExecutionStatus, IncidentState, PrincipalType, Role
from core.models.evidence import EvidenceItem
from core.models.guided import AirflowConnectionView, SolutionCard
from core.models.pipeline import PipelineRegistration
from core.models.remediation import ApprovalRecord, RemediationPlan, compute_plan_hash
from core.safety.check_declaration import CheckTaskDeclaration
from core.safety.declaration import IdempotencyDeclaration
from core.models.report import UniversalTriageReport
from core.remediation.audit import AuditStore
from database.schema import has_tables, initialise_new
from database.models import (
    PrincipalGrantRow,
    PasswordMustChangeRow,
    AirflowConnectionCredentialRow,
    AirflowConnectionRow,
    AirflowConnectionWebRow,
    ApprovalRow,
    AuditRow,
    Base,
    CheckTaskDeclarationRow,
    CredentialRow,
    EvidenceRow,
    ExecutionRow,
    FeedbackRow,
    FlagRow,
    IdempotencyDeclarationRow,
    IncidentRow,
    PipelineRow,
    PlanHistoryRow,
    PlanRow,
    PrincipalRow,
    ReportRow,
    SessionRow,
    SolutionCardRow,
)
from security.auth import (
    OPERATOR_CLI,
    CredentialStore,
    PrincipalGrants,
    PrincipalStore,
    StoredCredential,
    StoredPrincipal,
    StoredSession,
    unusable_token_hash,
)

HALTED_FLAG = "healing_halted"
LLM_CONSENT_FLAG = "llm_consent:"  # + connection id (SPEC B3)


def engine_url(url: str) -> str:
    """Plain ``postgresql://`` / ``postgres://`` URLs use the installed psycopg 3 driver
    (SQLAlchemy would otherwise look for psycopg2). Explicit ``+driver`` URLs are left alone."""
    for prefix in ("postgresql://", "postgres://"):
        if url.startswith(prefix):
            return "postgresql+psycopg://" + url[len(prefix):]
    return url


def redacted(url: str) -> str:
    """The URL with any password masked, safe for logs and CLI output."""
    return make_url(engine_url(url)).render_as_string(hide_password=True)


class Database:
    def __init__(self, url: str) -> None:
        url = engine_url(url)
        kwargs: dict[str, Any] = {}
        if url.startswith("sqlite"):
            kwargs["connect_args"] = {"check_same_thread": False}
            if url in ("sqlite://", "sqlite:///:memory:"):
                kwargs["poolclass"] = StaticPool
        else:
            kwargs["pool_pre_ping"] = True  # drop connections the server closed (restart, idle timeout)
        self.engine: Engine = create_engine(url, **kwargs)
        self.dialect = self.engine.dialect.name
        self._sessions = sessionmaker(self.engine, expire_on_commit=False)
        # SPEC B6: only a new, empty database gets tables (at the current schema version). An existing one is
        # opened as it is, never altered; its version is checked by database.schema.require_current.
        if not has_tables(self.engine):
            Base.metadata.create_all(self.engine)
            initialise_new(self.engine)

    @contextmanager
    def session(self) -> Iterator[Session]:
        session = self._sessions()
        try:
            yield session
            session.commit()
        except SQLAlchemyError as exc:
            session.rollback()
            raise StoreError(f"database error: {type(exc).__name__}") from exc
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def ping(self) -> bool:
        try:
            with self.session() as s:
                s.execute(select(1))
            return True
        except StoreError:
            return False


def _iso(value: datetime) -> str:
    return value.isoformat()


# ----------------------------------------------------------------------------- healing store


class SqlHealingStore(HealingStore):
    def __init__(self, db: Database) -> None:
        self._db = db

    # incidents
    def save_incident(self, record: IncidentRecord) -> None:
        data = record.model_dump(mode="json")
        evidence = data.pop("evidence")
        with self._db.session() as s:
            row = s.get(IncidentRow, record.incident_id)
            if row is None:
                s.add(IncidentRow(incident_id=record.incident_id, pipeline_id=record.event.pipeline_id,
                                  state=record.state.value, data=data, created_at=_iso(utcnow())))
            else:
                row.state, row.data = record.state.value, data
            s.flush()
            known = set(s.scalars(select(EvidenceRow.evidence_id).where(EvidenceRow.incident_id == record.incident_id)))
            for item in record.evidence:
                if item.evidence_id not in known:
                    known.add(item.evidence_id)
                    s.add(EvidenceRow(incident_id=record.incident_id, evidence_id=item.evidence_id,
                                      investigation_cycle=item.provenance.investigation_cycle,
                                      data=item.model_dump(mode="json")))

    # current pipeline registrations: the same table Repository.save_pipeline writes (POST /pipelines/register)
    def save_registration(self, registration: PipelineRegistration) -> None:
        Repository(self._db).save_pipeline(registration, "healing-store")

    def current_registration(self, pipeline_id: str) -> PipelineRegistration | None:
        return Repository(self._db).get_pipeline(pipeline_id)

    def _evidence(self, s: Session, incident_id: str) -> list[EvidenceItem]:
        rows = s.scalars(select(EvidenceRow).where(EvidenceRow.incident_id == incident_id).order_by(EvidenceRow.id))
        return [EvidenceItem.model_validate(r.data) for r in rows]

    def get_incident(self, incident_id: str) -> IncidentRecord:
        with self._db.session() as s:
            row = s.get(IncidentRow, incident_id)
            if row is None:
                raise StoreError(f"unknown incident {incident_id}")
            return IncidentRecord.model_validate({**row.data, "state": row.state,
                                                  "evidence": [e.model_dump(mode="json") for e in self._evidence(s, incident_id)]})

    def set_incident_state(self, incident_id: str, state: IncidentState) -> None:
        with self._db.session() as s:
            row = s.get(IncidentRow, incident_id)
            if row is None:
                raise StoreError(f"unknown incident {incident_id}")
            row.state = state.value
            row.data = {**row.data, "state": state.value}

    def list_incidents(self) -> list[IncidentRecord]:
        with self._db.session() as s:
            ids = list(s.scalars(select(IncidentRow.incident_id).order_by(IncidentRow.created_at.desc())))
        return [self.get_incident(i) for i in ids]

    # plans
    def save_plan(self, plan: RemediationPlan) -> None:
        data = plan.model_dump(mode="json")
        with self._db.session() as s:
            row = s.get(PlanRow, plan.remediation_id)
            values = dict(incident_id=plan.incident_id, plan_version=plan.plan_version,
                          execution_status=plan.execution_status.value, approval_status=plan.approval_status.value,
                          action_execution_id=plan.action_execution_id, data=data)
            if row is None:
                s.add(PlanRow(remediation_id=plan.remediation_id, **values))
            else:
                for key, value in values.items():
                    setattr(row, key, value)
            s.add(PlanHistoryRow(remediation_id=plan.remediation_id, plan_version=plan.plan_version, data=data))

    def save_plan_if_unexecuted(self, plan: RemediationPlan, *, expected_version: int | None = None) -> bool:
        """One conditional UPDATE (atomic on SQLite and PostgreSQL): no stale overwrite of a moved-on plan."""
        data = plan.model_dump(mode="json")
        version = plan.plan_version if expected_version is None else expected_version
        with self._db.session() as s:
            changed = s.execute(
                update(PlanRow)
                .where(PlanRow.remediation_id == plan.remediation_id,
                       PlanRow.execution_status == ExecutionStatus.NOT_EXECUTED.value,
                       PlanRow.action_execution_id.is_(None), PlanRow.plan_version == version)
                .values(plan_version=plan.plan_version, execution_status=plan.execution_status.value,
                        approval_status=plan.approval_status.value, action_execution_id=plan.action_execution_id,
                        data=data))
            if changed.rowcount != 1:
                return False
            s.add(PlanHistoryRow(remediation_id=plan.remediation_id, plan_version=plan.plan_version, data=data))
            return True

    def get_plan(self, remediation_id: str) -> RemediationPlan:
        with self._db.session() as s:
            row = s.get(PlanRow, remediation_id)
            if row is None:
                raise StoreError(f"unknown plan {remediation_id}")
            return RemediationPlan.model_validate(row.data)

    def plans_with_status(self, statuses: set[ExecutionStatus]) -> list[RemediationPlan]:
        with self._db.session() as s:
            rows = s.scalars(select(PlanRow).where(PlanRow.execution_status.in_([x.value for x in statuses])))
            return [RemediationPlan.model_validate(r.data) for r in rows]

    def all_plans(self) -> list[RemediationPlan]:
        with self._db.session() as s:
            return [RemediationPlan.model_validate(r.data) for r in s.scalars(select(PlanRow))]

    def plans_for_incident(self, incident_id: str) -> list[RemediationPlan]:
        with self._db.session() as s:
            rows = s.scalars(select(PlanRow).where(PlanRow.incident_id == incident_id))
            return [RemediationPlan.model_validate(r.data) for r in rows]

    def plan_history(self, remediation_id: str) -> list[RemediationPlan]:
        with self._db.session() as s:
            rows = s.scalars(select(PlanHistoryRow).where(PlanHistoryRow.remediation_id == remediation_id)
                             .order_by(PlanHistoryRow.id))
            return [RemediationPlan.model_validate(r.data) for r in rows]

    # approvals (append-only, except the single-use ``consumed`` flag set by write_ahead)
    def add_approval(self, record: ApprovalRecord) -> None:
        with self._db.session() as s:
            s.add(ApprovalRow(approval_id=record.approval_id, remediation_id=record.remediation_id,
                              consumed=record.consumed, data=record.model_dump(mode="json")))

    def approvals_for(self, remediation_id: str) -> list[ApprovalRecord]:
        with self._db.session() as s:
            rows = s.scalars(select(ApprovalRow).where(ApprovalRow.remediation_id == remediation_id)
                             .order_by(ApprovalRow.approval_id))
            return [ApprovalRecord.model_validate({**r.data, "consumed": r.consumed}) for r in rows]

    # execution
    def write_ahead(self, remediation_id: str, *, expected_hash: str, approval_ids: list[str],
                    action_execution_id: str, idempotency_key: str, now: datetime) -> RemediationPlan | None:
        session = self._db._sessions()
        try:
            row = session.get(PlanRow, remediation_id)
            if row is None or row.execution_status != ExecutionStatus.NOT_EXECUTED.value or row.action_execution_id:
                session.rollback()
                return None
            plan = RemediationPlan.model_validate(row.data)
            if compute_plan_hash(plan) != expected_hash or not approval_ids:
                session.rollback()
                return None
            queued = revalidated(plan, execution_status=ExecutionStatus.QUEUED,
                                 action_execution_id=action_execution_id, idempotency_key=idempotency_key)
            changed = session.execute(
                update(PlanRow)
                .where(PlanRow.remediation_id == remediation_id,
                       PlanRow.execution_status == ExecutionStatus.NOT_EXECUTED.value,
                       PlanRow.action_execution_id.is_(None))
                .values(execution_status=ExecutionStatus.QUEUED.value, action_execution_id=action_execution_id,
                        data=queued.model_dump(mode="json")))
            if changed.rowcount != 1:
                session.rollback()
                return None
            for approval_id in set(approval_ids):
                consumed = session.execute(
                    update(ApprovalRow)
                    .where(ApprovalRow.approval_id == approval_id, ApprovalRow.remediation_id == remediation_id,
                           ApprovalRow.consumed.is_(False))
                    .values(consumed=True))
                if consumed.rowcount != 1:
                    session.rollback()
                    return None
            session.add(ExecutionRow(action_execution_id=action_execution_id, remediation_id=remediation_id,
                                     incident_id=plan.incident_id, dag_id=plan.target.dag_id if plan.target else "",
                                     idempotency_key=idempotency_key, execution_mode=plan.execution_mode.value,
                                     queued_at=_iso(now)))
            session.add(PlanHistoryRow(remediation_id=remediation_id, plan_version=queued.plan_version,
                                       data=queued.model_dump(mode="json")))
            session.commit()
            return queued
        except IntegrityError:
            session.rollback()
            return None
        except SQLAlchemyError as exc:
            session.rollback()
            raise StoreError(f"write-ahead failed: {type(exc).__name__}") from exc
        finally:
            session.close()

    def executions(self) -> list[ExecutionRecord]:
        with self._db.session() as s:
            return [ExecutionRecord(action_execution_id=r.action_execution_id, remediation_id=r.remediation_id,
                                    incident_id=r.incident_id, dag_id=r.dag_id, idempotency_key=r.idempotency_key,
                                    execution_mode=r.execution_mode, queued_at=datetime.fromisoformat(r.queued_at))
                    for r in s.scalars(select(ExecutionRow))]

    # kill switch
    def set_halted(self, halted: bool) -> None:
        with self._db.session() as s:
            row = s.get(FlagRow, HALTED_FLAG)
            if row is None:
                s.add(FlagRow(key=HALTED_FLAG, value=str(halted).lower()))
            else:
                row.value = str(halted).lower()

    def is_halted(self) -> bool:
        with self._db.session() as s:
            row = s.get(FlagRow, HALTED_FLAG)
            return row is not None and row.value == "true"

    # per-connection LLM consent (SPEC B3): a switch, stored like the halt flag; no row means off
    def set_llm_consent(self, connection_id: str, consent: bool) -> None:
        with self._db.session() as s:
            key = f"{LLM_CONSENT_FLAG}{connection_id}"
            row = s.get(FlagRow, key)
            if row is None:
                s.add(FlagRow(key=key, value=str(consent).lower()))
            else:
                row.value = str(consent).lower()

    def llm_consent(self, connection_id: str) -> bool:
        with self._db.session() as s:
            row = s.get(FlagRow, f"{LLM_CONSENT_FLAG}{connection_id}")
            return row is not None and row.value == "true"

    # owner idempotency declarations (SPEC F1)
    def get_declaration(self, pipeline_id: str, task_id: str) -> IdempotencyDeclaration | None:
        with self._db.session() as s:
            row = s.get(IdempotencyDeclarationRow, (pipeline_id, task_id))
            return None if row is None else IdempotencyDeclaration.model_validate(row.data)

    def save_declaration(self, declaration: IdempotencyDeclaration) -> None:
        data = declaration.model_dump(mode="json")
        with self._db.session() as s:
            row = s.get(IdempotencyDeclarationRow, (declaration.pipeline_id, declaration.task_id))
            if row is None:
                s.add(IdempotencyDeclarationRow(pipeline_id=declaration.pipeline_id, task_id=declaration.task_id,
                                                data=data))
            else:
                row.data = data

    def declarations_for(self, pipeline_id: str) -> list[IdempotencyDeclaration]:
        with self._db.session() as s:
            rows = s.scalars(select(IdempotencyDeclarationRow).where(IdempotencyDeclarationRow.pipeline_id == pipeline_id)
                             .order_by(IdempotencyDeclarationRow.task_id))
            return [IdempotencyDeclaration.model_validate(r.data) for r in rows]

    # declared check tasks (SPEC L9a)
    def get_check_declaration(self, pipeline_id: str, task_id: str) -> CheckTaskDeclaration | None:
        with self._db.session() as s:
            row = s.get(CheckTaskDeclarationRow, (pipeline_id, task_id))
            return None if row is None else CheckTaskDeclaration.model_validate(row.data)

    def save_check_declaration(self, declaration: CheckTaskDeclaration) -> None:
        data = declaration.model_dump(mode="json")
        with self._db.session() as s:
            row = s.get(CheckTaskDeclarationRow, (declaration.pipeline_id, declaration.task_id))
            if row is None:
                s.add(CheckTaskDeclarationRow(pipeline_id=declaration.pipeline_id, task_id=declaration.task_id,
                                              data=data))
            else:
                row.data = data

    def check_declarations_for(self, pipeline_id: str) -> list[CheckTaskDeclaration]:
        with self._db.session() as s:
            rows = s.scalars(select(CheckTaskDeclarationRow).where(CheckTaskDeclarationRow.pipeline_id == pipeline_id)
                             .order_by(CheckTaskDeclarationRow.task_id))
            return [CheckTaskDeclaration.model_validate(r.data) for r in rows]


# ----------------------------------------------------------------------------- audit


class SqlAuditStore(AuditStore):
    """Append-only. There is deliberately no update or delete method."""

    def __init__(self, db: Database) -> None:
        self._db = db

    def append(self, event: AuditEvent) -> None:
        with self._db.session() as s:
            s.add(AuditRow(seq=event.seq, incident_id=event.incident_id, event_type=event.event_type.value,
                           hash=event.hash, data=event.model_dump(mode="json")))

    def all(self) -> tuple[AuditEvent, ...]:
        with self._db.session() as s:
            return tuple(AuditEvent.model_validate(r.data) for r in s.scalars(select(AuditRow).order_by(AuditRow.seq)))

    def last(self) -> AuditEvent | None:
        with self._db.session() as s:
            row = s.scalars(select(AuditRow).order_by(AuditRow.seq.desc()).limit(1)).first()
            return AuditEvent.model_validate(row.data) if row else None

    def for_incident(self, incident_id: str) -> tuple[AuditEvent, ...]:
        with self._db.session() as s:
            rows = s.scalars(select(AuditRow).where(AuditRow.incident_id == incident_id).order_by(AuditRow.seq))
            return tuple(AuditEvent.model_validate(r.data) for r in rows)


# ----------------------------------------------------------------------------- principals


def _stored(row: PrincipalRow) -> StoredPrincipal:
    return StoredPrincipal(
        principal=Principal(principal_id=row.principal_id, principal_type=PrincipalType(row.principal_type),
                            roles=frozenset(Role(r) for r in row.roles), auth_method="token"),
        token_hash=row.token_hash, disabled=row.disabled)


class SqlPrincipalStore(PrincipalStore):
    def __init__(self, db: Database) -> None:
        self._db = db

    def add(self, stored: StoredPrincipal) -> None:
        p = stored.principal
        try:
            with self._db.session() as s:
                if s.get(PrincipalRow, p.principal_id) is not None:
                    raise ValueError(f"principal {p.principal_id!r} already exists")
                s.add(PrincipalRow(principal_id=p.principal_id, principal_type=p.principal_type.value,
                                   roles=sorted(r.value for r in p.roles), token_hash=stored.token_hash,
                                   disabled=stored.disabled, created_at=_iso(utcnow())))
        except StoreError as exc:
            raise ValueError(f"could not add principal {p.principal_id!r}") from exc

    def find_by_token_hash(self, token_hash: str) -> StoredPrincipal | None:
        with self._db.session() as s:
            row = s.scalars(select(PrincipalRow).where(PrincipalRow.token_hash == token_hash)).first()
            return _stored(row) if row else None

    def find_by_id(self, principal_id: str) -> StoredPrincipal | None:
        with self._db.session() as s:
            row = s.get(PrincipalRow, principal_id)
            return _stored(row) if row else None

    def grants(self, principal_id: str) -> PrincipalGrants:
        with self._db.session() as s:
            row = s.get(PrincipalGrantRow, principal_id)
            return PrincipalGrants() if row is None else PrincipalGrants.model_validate(row.data)

    def record_grants(self, principal_id: str, grants: PrincipalGrants) -> None:
        with self._db.session() as s:
            self._put_grants(s, principal_id, grants)

    @staticmethod
    def _put_grants(s: Session, principal_id: str, grants: PrincipalGrants) -> None:
        row = s.get(PrincipalGrantRow, principal_id)
        if row is None:
            s.add(PrincipalGrantRow(principal_id=principal_id, data=grants.model_dump(mode="json")))
        else:
            row.data = grants.model_dump(mode="json")

    def update(self, principal_id: str, *, roles: frozenset[Role] | None = None, disabled: bool | None = None,
               by: str = OPERATOR_CLI) -> None:
        """Change roles or disable. A role newly given is recorded as given by ``by`` (SPEC L5)."""
        with self._db.session() as s:
            row = s.get(PrincipalRow, principal_id)
            if row is None:
                raise KeyError(principal_id)
            if roles is not None:
                old = frozenset(Role(r) for r in row.roles)
                grant_row = s.get(PrincipalGrantRow, principal_id)
                current = PrincipalGrants() if grant_row is None else PrincipalGrants.model_validate(grant_row.data)
                self._put_grants(s, principal_id, current.after_roles_change(old, roles, by))
                row.roles = sorted(r.value for r in roles)
            if disabled is not None:
                row.disabled = disabled
            if disabled:  # SPEC Part O: the token dies with the disable; re-enabling never revives it
                row.token_hash = unusable_token_hash()

    def ids(self) -> list[str]:  # defined before list(), which would shadow the builtin in this class body
        with self._db.session() as s:
            return [*s.scalars(select(PrincipalRow.principal_id).order_by(PrincipalRow.principal_id))]

    def list(self) -> list[Principal]:
        with self._db.session() as s:
            return [_stored(r).principal for r in s.scalars(select(PrincipalRow).order_by(PrincipalRow.principal_id))]


class SqlCredentialStore(CredentialStore):
    """Password hashes and sign-in sessions. Only hashes are stored; never a password or session token."""

    def __init__(self, db: Database) -> None:
        self._db = db

    def get_credential(self, principal_id: str) -> StoredCredential | None:
        with self._db.session() as s:
            row = s.get(CredentialRow, principal_id)
            if row is None:
                return None
            return StoredCredential(principal_id=row.principal_id, password_hash=row.password_hash,
                                    failed_attempts=row.failed_attempts,
                                    locked_until=datetime.fromisoformat(row.locked_until) if row.locked_until else None,
                                    must_change=s.get(PasswordMustChangeRow, principal_id) is not None)

    def save_credential(self, credential: StoredCredential) -> None:
        with self._db.session() as s:
            row = s.get(CredentialRow, credential.principal_id) or CredentialRow(principal_id=credential.principal_id)
            row.password_hash = credential.password_hash
            row.failed_attempts = credential.failed_attempts
            row.locked_until = _iso(credential.locked_until) if credential.locked_until else None
            s.add(row)
            mark = s.get(PasswordMustChangeRow, credential.principal_id)
            if credential.must_change and mark is None:
                s.add(PasswordMustChangeRow(principal_id=credential.principal_id, set_at=_iso(utcnow())))
            elif not credential.must_change and mark is not None:
                s.delete(mark)

    def add_session(self, session: StoredSession) -> None:
        with self._db.session() as s:
            s.add(SessionRow(session_hash=session.session_hash, principal_id=session.principal_id,
                             created_at=_iso(session.created_at), expires_at=_iso(session.expires_at),
                             revoked=session.revoked))

    def find_session(self, session_hash: str) -> StoredSession | None:
        with self._db.session() as s:
            row = s.get(SessionRow, session_hash)
            if row is None:
                return None
            return StoredSession(session_hash=row.session_hash, principal_id=row.principal_id,
                                 created_at=datetime.fromisoformat(row.created_at),
                                 expires_at=datetime.fromisoformat(row.expires_at), revoked=row.revoked)

    def revoke_session(self, session_hash: str) -> None:
        with self._db.session() as s:
            s.execute(update(SessionRow).where(SessionRow.session_hash == session_hash).values(revoked=True))

    def revoke_sessions_for(self, principal_id: str) -> None:
        with self._db.session() as s:
            s.execute(update(SessionRow).where(SessionRow.principal_id == principal_id).values(revoked=True))


# ----------------------------------------------------------------------------- pipelines, reports, feedback


class Repository:
    def __init__(self, db: Database) -> None:
        self._db = db

    def save_pipeline(self, registration: PipelineRegistration, registered_by: str) -> None:
        with self._db.session() as s:
            row = s.get(PipelineRow, registration.pipeline_id)
            data = registration.model_dump(mode="json")
            if row is None:
                s.add(PipelineRow(pipeline_id=registration.pipeline_id, platform=registration.platform, data=data,
                                  registered_by=registered_by, registered_at=_iso(utcnow())))
            else:
                row.platform, row.data, row.registered_by = registration.platform, data, registered_by

    def get_pipeline(self, pipeline_id: str) -> PipelineRegistration | None:
        with self._db.session() as s:
            row = s.get(PipelineRow, pipeline_id)
            return PipelineRegistration.model_validate(row.data) if row else None

    def list_pipelines(self) -> list[PipelineRegistration]:
        with self._db.session() as s:
            return [PipelineRegistration.model_validate(r.data)
                    for r in s.scalars(select(PipelineRow).order_by(PipelineRow.pipeline_id))]

    def save_report(self, report: UniversalTriageReport) -> int:
        cycle = report.investigation_cycles[-1].cycle if report.investigation_cycles else 1
        with self._db.session() as s:
            row = ReportRow(incident_id=report.incident_id, investigation_cycle=cycle,
                            created_at=_iso(report.created_at), data=report.model_dump(mode="json"))
            s.add(row)
            s.flush()
            return row.id

    # The only report fields a person may change after triage (feedback). Evidence, the plan and every computed
    # verdict in a stored report are never rewritten.
    REPORT_FEEDBACK_FIELDS = frozenset({"feedback_status", "actual_root_cause", "human_note"})

    def update_latest_report(self, incident_id: str, **fields: Any) -> UniversalTriageReport | None:
        refused = set(fields) - self.REPORT_FEEDBACK_FIELDS
        if refused:
            raise ValueError(f"report fields {sorted(refused)} cannot be changed after triage")
        with self._db.session() as s:
            row = s.scalars(select(ReportRow).where(ReportRow.incident_id == incident_id)
                            .order_by(ReportRow.id.desc()).limit(1)).first()
            if row is None:
                return None
            report = UniversalTriageReport.model_validate({**row.data, **fields})
            row.data = report.model_dump(mode="json")
            return report

    def latest_report(self, incident_id: str) -> UniversalTriageReport | None:
        with self._db.session() as s:
            row = s.scalars(select(ReportRow).where(ReportRow.incident_id == incident_id)
                            .order_by(ReportRow.id.desc()).limit(1)).first()
            return UniversalTriageReport.model_validate(row.data) if row else None

    def reports(self, incident_id: str | None = None) -> list[UniversalTriageReport]:
        with self._db.session() as s:
            query = select(ReportRow).order_by(ReportRow.id.desc())
            if incident_id:
                query = query.where(ReportRow.incident_id == incident_id)
            return [UniversalTriageReport.model_validate(r.data) for r in s.scalars(query)]

    def latest_reports(self) -> list[UniversalTriageReport]:
        with self._db.session() as s:
            latest = select(func.max(ReportRow.id)).group_by(ReportRow.incident_id)
            rows = s.scalars(select(ReportRow).where(ReportRow.id.in_(latest)).order_by(ReportRow.id.desc()))
            return [UniversalTriageReport.model_validate(r.data) for r in rows]

    def add_feedback(self, incident_id: str, principal_id: str, data: dict[str, Any]) -> None:
        with self._db.session() as s:
            s.add(FeedbackRow(incident_id=incident_id, principal_id=principal_id, created_at=_iso(utcnow()), data=data))

    def feedback(self, incident_id: str) -> list[dict[str, Any]]:
        with self._db.session() as s:
            rows = s.scalars(select(FeedbackRow).where(FeedbackRow.incident_id == incident_id).order_by(FeedbackRow.id))
            return [{"principal_id": r.principal_id, "created_at": r.created_at, **r.data} for r in rows]


# ----------------------------------------------------------------------------- Phase 7: connections + cards


class StoredConnection(BaseModel):
    """A connection as persisted: the public view plus the sealed credential blobs (never plaintext)."""

    view: AirflowConnectionView
    read_secret: str
    write_secret: str | None = None


class CredentialState(BaseModel):
    """SPEC B4: a connection's credential version (new on every replacement or removal, never reused) and its last
    write-access check. A connection stored before schema version 2 has version 0 and no check."""

    credential_version: int = 0
    write_check: WriteCheckRecord | None = None


_KEEP: Any = object()
DELETED_AUTH = "deleted"  # SPEC Part X: a deleted connection's row keeps only its id and this marker
IN_FLIGHT = (ExecutionStatus.QUEUED.value, ExecutionStatus.RUNNING.value, ExecutionStatus.UNCERTAIN.value)


class ConnectionInFlight(StoreError):
    """A plan of the connection's pipelines is QUEUED, RUNNING or UNCERTAIN: deleting is refused."""


class ConnectionRepository:
    def __init__(self, db: Database) -> None:
        self._db = db

    def credential_state(self, connection_id: str) -> CredentialState:
        with self._db.session() as s:
            row = s.get(AirflowConnectionCredentialRow, connection_id)
            return CredentialState() if row is None else CredentialState.model_validate(row.data)

    def _put_state(self, s: Session, connection_id: str, state: CredentialState) -> None:
        row = s.get(AirflowConnectionCredentialRow, connection_id)
        data = state.model_dump(mode="json")
        if row is None:
            s.add(AirflowConnectionCredentialRow(connection_id=connection_id, data=data))
        else:
            row.data = data

    def set_write_check(self, connection_id: str, credential_version: int, check: WriteCheckRecord | None) -> bool:
        """Record a check for ``credential_version``; refused (False) when the version moved on meanwhile."""
        with self._db.session() as s:
            row = s.get(AirflowConnectionCredentialRow, connection_id)
            state = CredentialState() if row is None else CredentialState.model_validate(row.data)
            if state.credential_version != credential_version:
                return False
            self._put_state(s, connection_id, state.model_copy(update={"write_check": check}))
            return True

    def replace_credentials(self, connection_id: str, *, expected_version: int, read_secret: str = _KEEP,
                            read_auth: str = _KEEP, write_secret: str | None = _KEEP,
                            write_check: WriteCheckRecord | None = None) -> int:
        """Replace or remove credentials and move to a new credential version, in one transaction. Refused when the
        version is no longer ``expected_version`` (another change won). Returns the new version."""
        with self._db.session() as s:
            row = s.get(AirflowConnectionRow, connection_id)
            if row is None:
                raise StoreError(f"unknown connection {connection_id}")
            state_row = s.get(AirflowConnectionCredentialRow, connection_id)
            state = CredentialState() if state_row is None else CredentialState.model_validate(state_row.data)
            if state.credential_version != expected_version:
                raise StoreError("the connection's credentials changed meanwhile; reload and try again")
            if read_secret is not _KEEP:
                row.read_secret = read_secret
            if read_auth is not _KEEP:
                row.read_auth = read_auth
            if write_secret is not _KEEP:
                row.write_secret = write_secret
            new_version = expected_version + 1
            self._put_state(s, connection_id, CredentialState(credential_version=new_version, write_check=write_check))
            return new_version

    @staticmethod
    def _stored(row: AirflowConnectionRow, web_url: str | None) -> StoredConnection:
        view = AirflowConnectionView(connection_id=row.connection_id, platform=row.platform or "airflow",
                                     name=row.name, base_url=row.base_url,
                                     api_version=row.api_version, environment=row.environment,
                                     read_auth=row.read_auth, write_configured=bool(row.write_secret),
                                     created_by=row.created_by, created_at=datetime.fromisoformat(row.created_at),
                                     web_url=web_url)
        return StoredConnection(view=view, read_secret=row.read_secret, write_secret=row.write_secret)

    def save(self, view: AirflowConnectionView, read_secret: str) -> None:
        with self._db.session() as s:
            s.add(AirflowConnectionCredentialRow(connection_id=view.connection_id,
                                                 data=CredentialState(credential_version=1).model_dump(mode="json")))
            s.add(AirflowConnectionRow(connection_id=view.connection_id, platform=view.platform, name=view.name,
                                       base_url=view.base_url,
                                       api_version=view.api_version, environment=view.environment,
                                       read_auth=view.read_auth, read_secret=read_secret, write_secret=None,
                                       created_by=view.created_by, created_at=_iso(view.created_at)))
            if view.web_url:
                s.add(AirflowConnectionWebRow(connection_id=view.connection_id, web_url=view.web_url))

    def get(self, connection_id: str) -> StoredConnection | None:
        """None for an unknown or deleted connection: nothing can be read from or saved to a deleted one."""
        with self._db.session() as s:
            row = s.get(AirflowConnectionRow, connection_id)
            web = s.get(AirflowConnectionWebRow, connection_id)
            if row is None or row.read_auth == DELETED_AUTH:
                return None
            return self._stored(row, web.web_url if web else None)

    def list(self) -> list[StoredConnection]:
        with self._db.session() as s:
            web = {w.connection_id: w.web_url for w in s.scalars(select(AirflowConnectionWebRow))}
            rows = s.scalars(select(AirflowConnectionRow).where(AirflowConnectionRow.read_auth != DELETED_AUTH)
                             .order_by(AirflowConnectionRow.created_at))
            return [self._stored(r, web.get(r.connection_id)) for r in rows]

    def delete(self, connection_id: str, *, pipeline_ids: "list[str]", incident_ids: "list[str]",
               blocked: "list[RemediationPlan]") -> None:  # quoted: list() above shadows the builtin here
        """SPEC Part X, in one transaction: refuse while a plan of ``incident_ids`` is in flight; block each plan in
        ``blocked`` (only if still unexecuted); wipe the credentials, check, consent, name and URLs (the row keeps
        its id and DELETED_AUTH); unregister ``pipeline_ids`` with their declarations. Any refusal rolls back all."""
        with self._db.session() as s:
            row = s.get(AirflowConnectionRow, connection_id)
            if row is None or row.read_auth == DELETED_AUTH:
                raise StoreError(f"unknown connection {connection_id}")
            if incident_ids and s.scalars(select(PlanRow.remediation_id).where(
                    PlanRow.incident_id.in_(incident_ids), PlanRow.execution_status.in_(IN_FLIGHT))).first():
                raise ConnectionInFlight("a recovery of this connection's pipelines is in flight (QUEUED, RUNNING or "
                                         "UNCERTAIN); delete the connection after it has finished")
            for plan in blocked:
                data = plan.model_dump(mode="json")
                changed = s.execute(
                    update(PlanRow).where(PlanRow.remediation_id == plan.remediation_id,
                                          PlanRow.execution_status == ExecutionStatus.NOT_EXECUTED.value,
                                          PlanRow.action_execution_id.is_(None))
                    .values(execution_status=plan.execution_status.value, approval_status=plan.approval_status.value,
                            data=data))
                if changed.rowcount != 1:
                    raise StoreError("a plan of this connection changed meanwhile; nothing was deleted, try again")
                s.add(PlanHistoryRow(remediation_id=plan.remediation_id, plan_version=plan.plan_version, data=data))
            row.name = row.base_url = row.read_secret = ""
            row.read_auth, row.write_secret = DELETED_AUTH, None
            web = s.get(AirflowConnectionWebRow, connection_id)
            if web is not None:
                s.delete(web)
            state_row = s.get(AirflowConnectionCredentialRow, connection_id)
            state = CredentialState() if state_row is None else CredentialState.model_validate(state_row.data)
            self._put_state(s, connection_id, CredentialState(credential_version=state.credential_version + 1))
            consent = s.get(FlagRow, f"{LLM_CONSENT_FLAG}{connection_id}")
            if consent is not None:
                s.delete(consent)
            for pipeline_id in pipeline_ids:
                for model in (IdempotencyDeclarationRow, CheckTaskDeclarationRow):
                    for declaration in s.scalars(select(model).where(model.pipeline_id == pipeline_id)):
                        s.delete(declaration)
                pipeline = s.get(PipelineRow, pipeline_id)
                if pipeline is not None:
                    s.delete(pipeline)

    def set_web_url(self, connection_id: str, web_url: str | None) -> None:
        with self._db.session() as s:
            if s.get(AirflowConnectionRow, connection_id) is None:
                raise StoreError(f"unknown connection {connection_id}")
            row = s.get(AirflowConnectionWebRow, connection_id)
            if web_url is None:
                if row is not None:
                    s.delete(row)
            elif row is None:
                s.add(AirflowConnectionWebRow(connection_id=connection_id, web_url=web_url))
            else:
                row.web_url = web_url

    def set_write_secret(self, connection_id: str, sealed: str | None) -> None:
        with self._db.session() as s:
            row = s.get(AirflowConnectionRow, connection_id)
            if row is None:
                raise StoreError(f"unknown connection {connection_id}")
            row.write_secret = sealed


class CardRepository:
    def __init__(self, db: Database) -> None:
        self._db = db

    def save(self, card: SolutionCard) -> None:
        with self._db.session() as s:
            s.add(SolutionCardRow(incident_id=card.incident_id, investigation_cycle=card.investigation_cycle,
                                  created_at=_iso(card.created_at), data=card.model_dump(mode="json")))

    def latest(self, incident_id: str) -> SolutionCard | None:
        with self._db.session() as s:
            row = s.scalars(select(SolutionCardRow).where(SolutionCardRow.incident_id == incident_id)
                            .order_by(SolutionCardRow.id.desc()).limit(1)).first()
            return None if row is None else SolutionCard.model_validate(row.data)
