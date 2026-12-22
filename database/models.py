"""SQLAlchemy models (SQLite by default; PostgreSQL via DATABASE_URL).

Domain objects are stored as validated Pydantic JSON (``data``) next to the columns that queries and
compare-and-set conditions need. Rows are re-validated through the Pydantic models when read, so a
hand-edited row that breaks a model invariant fails loudly instead of flowing into the healing path.

The audit table is append-only: the repository exposes no update or delete for it, and each row
carries the hash chain so tampering is detectable (``verify_audit_chain``).
"""

from sqlalchemy import JSON, Boolean, ForeignKey, Index, Integer, String, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class PipelineRow(Base):
    __tablename__ = "pipelines"

    pipeline_id: Mapped[str] = mapped_column(String(250), primary_key=True)
    platform: Mapped[str] = mapped_column(String(64))
    data: Mapped[dict] = mapped_column(JSON)
    registered_by: Mapped[str] = mapped_column(String(128))
    registered_at: Mapped[str] = mapped_column(String(40))


class IncidentRow(Base):
    __tablename__ = "incidents"

    incident_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    pipeline_id: Mapped[str] = mapped_column(String(250), index=True)
    state: Mapped[str] = mapped_column(String(40), index=True)
    data: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[str] = mapped_column(String(40))


class EvidenceRow(Base):
    __tablename__ = "evidence"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    incident_id: Mapped[str] = mapped_column(ForeignKey("incidents.incident_id"), index=True)
    evidence_id: Mapped[str] = mapped_column(String(128))
    investigation_cycle: Mapped[int] = mapped_column(Integer)
    data: Mapped[dict] = mapped_column(JSON)

    __table_args__ = (Index("ux_evidence_incident_id", "incident_id", "evidence_id", unique=True),)


class ReportRow(Base):
    __tablename__ = "reports"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    incident_id: Mapped[str] = mapped_column(String(64), index=True)
    investigation_cycle: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[str] = mapped_column(String(40))
    data: Mapped[dict] = mapped_column(JSON)


class PlanRow(Base):
    __tablename__ = "plans"

    remediation_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    incident_id: Mapped[str] = mapped_column(String(64), index=True)
    plan_version: Mapped[int] = mapped_column(Integer)
    execution_status: Mapped[str] = mapped_column(String(20), index=True)
    approval_status: Mapped[str] = mapped_column(String(20), index=True)
    action_execution_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    data: Mapped[dict] = mapped_column(JSON)


class PlanHistoryRow(Base):
    __tablename__ = "plan_history"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    remediation_id: Mapped[str] = mapped_column(String(128), index=True)
    plan_version: Mapped[int] = mapped_column(Integer)
    data: Mapped[dict] = mapped_column(JSON)


class ApprovalRow(Base):
    __tablename__ = "approvals"

    approval_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    remediation_id: Mapped[str] = mapped_column(String(128), index=True)
    consumed: Mapped[bool] = mapped_column(Boolean, default=False)
    data: Mapped[dict] = mapped_column(JSON)


class ExecutionRow(Base):
    __tablename__ = "executions"

    action_execution_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    remediation_id: Mapped[str] = mapped_column(String(128), index=True)
    incident_id: Mapped[str] = mapped_column(String(64), index=True)
    dag_id: Mapped[str] = mapped_column(String(250), index=True)
    idempotency_key: Mapped[str] = mapped_column(String(64), unique=True)
    execution_mode: Mapped[str] = mapped_column(String(10))
    queued_at: Mapped[str] = mapped_column(String(40))


class AuditRow(Base):
    __tablename__ = "audit_events"

    seq: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    # also holds non-incident keys such as "pipeline:<pipeline_id>" and "auth:<principal_id>"
    incident_id: Mapped[str] = mapped_column(String(400), index=True)
    event_type: Mapped[str] = mapped_column(String(64))
    hash: Mapped[str] = mapped_column(String(64), unique=True)
    data: Mapped[dict] = mapped_column(JSON)


class FeedbackRow(Base):
    __tablename__ = "feedback"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    incident_id: Mapped[str] = mapped_column(String(64), index=True)
    principal_id: Mapped[str] = mapped_column(String(128))
    created_at: Mapped[str] = mapped_column(String(40))
    data: Mapped[dict] = mapped_column(JSON)


class PrincipalRow(Base):
    __tablename__ = "principals"

    principal_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    principal_type: Mapped[str] = mapped_column(String(10))
    roles: Mapped[list] = mapped_column(JSON)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True)
    disabled: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[str] = mapped_column(String(40))


class PrincipalGrantRow(Base):
    """SPEC L5 (schema version 3): who created a principal and who last gave it each role. No row: the principal
    predates the record and was created with the CLI (the operator)."""

    __tablename__ = "principal_grants"

    principal_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    data: Mapped[dict] = mapped_column(JSON)


class CredentialRow(Base):
    """Password sign-in for HUMAN principals: a salted scrypt hash only, never the password."""

    __tablename__ = "credentials"

    principal_id: Mapped[str] = mapped_column(ForeignKey("principals.principal_id"), primary_key=True)
    password_hash: Mapped[str] = mapped_column(String(200))
    failed_attempts: Mapped[int] = mapped_column(Integer, default=0)
    locked_until: Mapped[str | None] = mapped_column(String(40), nullable=True)


class PasswordMustChangeRow(Base):
    """SPEC Part O (schema version 4): a principal whose password is a one-time value an ADMIN set. While a row
    exists, the principal may only change their password. No row: an ordinary password."""

    __tablename__ = "password_must_change"

    principal_id: Mapped[str] = mapped_column(ForeignKey("principals.principal_id"), primary_key=True)
    set_at: Mapped[str] = mapped_column(String(40))


class SessionRow(Base):
    """Sign-in sessions: the SHA-256 hash of the session token only, never the token."""

    __tablename__ = "sessions"

    session_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    principal_id: Mapped[str] = mapped_column(ForeignKey("principals.principal_id"), index=True)
    created_at: Mapped[str] = mapped_column(String(40))
    expires_at: Mapped[str] = mapped_column(String(40))
    revoked: Mapped[bool] = mapped_column(Boolean, default=False)


class FlagRow(Base):
    """Operational switches persisted across restarts (e.g. the admin healing halt)."""

    __tablename__ = "flags"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[str] = mapped_column(Text)


class AirflowConnectionRow(Base):
    """A connected platform (Phase 7, X1; SPEC Z3.2: any platform since schema version 5, so the table keeps its
    historical name). Credentials are stored only sealed by security.secret_store: env-variable references or Fernet
    ciphertext, never plaintext. Write credentials are separate and optional."""

    __tablename__ = "airflow_connections"

    connection_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    platform: Mapped[str] = mapped_column(String(32), default="airflow", server_default="airflow")
    name: Mapped[str] = mapped_column(String(128))
    base_url: Mapped[str] = mapped_column(String(2048))
    api_version: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(64))
    read_auth: Mapped[str] = mapped_column(String(16))
    read_secret: Mapped[str] = mapped_column(Text)
    write_secret: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_by: Mapped[str] = mapped_column(String(128))
    created_at: Mapped[str] = mapped_column(String(40))


class AirflowConnectionWebRow(Base):
    """A connection's browser address when it differs from its API address (Phase 2.4). Shown only as links.
    (Existing databases are no longer given new tables at startup: SPEC B6, see database/schema.py.)"""

    __tablename__ = "airflow_connection_web"

    connection_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    web_url: Mapped[str] = mapped_column(String(2048))


class AirflowConnectionCredentialRow(Base):
    """A connection's credential version and its last write-access check (SPEC B4, B5; schema version 2). The data
    holds no credential: the version is a counter and the check keeps a keyed fingerprint, never shown."""

    __tablename__ = "airflow_connection_credentials"

    connection_id: Mapped[str] = mapped_column(String(32), primary_key=True)
    data: Mapped[dict] = mapped_column(JSON)


class IdempotencyDeclarationRow(Base):
    """The current owner idempotency declaration of one task (SPEC F1). Its history (declare, re-confirm, revoke)
    is in the hash-chained audit log; this row is the state that rerun safety reads when it is used."""

    __tablename__ = "idempotency_declarations"

    pipeline_id: Mapped[str] = mapped_column(String(250), primary_key=True)
    task_id: Mapped[str] = mapped_column(String(250), primary_key=True)
    data: Mapped[dict] = mapped_column(JSON)


class CheckTaskDeclarationRow(Base):
    """The current declared check task of one task (SPEC L9a). Its history is in the hash-chained audit log; this
    row is the state verification reads when it is used."""

    __tablename__ = "check_task_declarations"

    pipeline_id: Mapped[str] = mapped_column(String(250), primary_key=True)
    task_id: Mapped[str] = mapped_column(String(250), primary_key=True)
    data: Mapped[dict] = mapped_column(JSON)


class SolutionCardRow(Base):
    """Solution cards (Phase 7, X3), one per investigation cycle. Read models only."""

    __tablename__ = "solution_cards"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    incident_id: Mapped[str] = mapped_column(String(64), index=True)
    investigation_cycle: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[str] = mapped_column(String(40))
    data: Mapped[dict] = mapped_column(JSON)


class SchemaVersionRow(Base):
    """SPEC B6: one row, the schema version of this database and the customer it belongs to (A8). Created with a
    new database; never created or altered on an existing one (the README lists the statements for each step)."""

    __tablename__ = "schema_version"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    version: Mapped[int] = mapped_column(Integer)
    customer_id: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[str] = mapped_column(String(40))
