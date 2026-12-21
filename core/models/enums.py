"""Enumerations for the universal data model (spec Part C, F, G, L)."""

from enum import Enum

from core.config import AuthProviderName, ExecutionMode

__all__ = [
    "ActionCapability",
    "ActionType",
    "ApprovalDecision",
    "ApprovalStatus",
    "AuditEventType",
    "AuthProviderName",
    "ClaimKind",
    "ConcurrencyStatus",
    "ConfidenceLevel",
    "DQGateFinding",
    "EvidenceCategory",
    "ExecutionMode",
    "ExecutionStatus",
    "FailureStage",
    "HypothesisStatus",
    "IncidentState",
    "LLMMode",
    "PrincipalType",
    "ReadCapability",
    "RecoveryScope",
    "Reliability",
    "RemediationClass",
    "ReportStatus",
    "RerunSafety",
    "RiskLevel",
    "Role",
    "Sensitivity",
    "StateMechanism",
    "StateStatus",
    "TargetWrite",
    "TaskType",
    "TemporalLabel",
    "VerificationDepth",
    "VerificationStatus",
    "WriteMode",
]


class ContentKind(str, Enum):
    """What an evidence item's text is (SPEC C2). A typed field, never a text convention: rules that expect a log line
    or a traceback ignore DAG_CODE_EXCERPT items (Part H)."""

    TEXT = "TEXT"
    DAG_CODE_EXCERPT = "DAG_CODE_EXCERPT"


class EvidenceCategory(str, Enum):
    LOG = "LOG"
    ERROR = "ERROR"
    STACK_TRACE = "STACK_TRACE"
    RUN_HISTORY = "RUN_HISTORY"
    SCHEMA = "SCHEMA"
    DATA_QUALITY = "DATA_QUALITY"
    ROW_COUNT = "ROW_COUNT"
    STATE = "STATE"
    TRANSACTION = "TRANSACTION"
    CODE_CHANGE = "CODE_CHANGE"
    LINEAGE = "LINEAGE"
    UPSTREAM = "UPSTREAM"
    DOWNSTREAM = "DOWNSTREAM"
    INFRASTRUCTURE = "INFRASTRUCTURE"
    CONFIGURATION = "CONFIGURATION"
    PERMISSION = "PERMISSION"
    NETWORK = "NETWORK"
    RESOURCE = "RESOURCE"
    OTHER = "OTHER"


class Reliability(str, Enum):
    HIGH = "HIGH"
    MEDIUM = "MEDIUM"
    LOW = "LOW"
    UNKNOWN = "UNKNOWN"


class Sensitivity(str, Enum):
    PUBLIC = "PUBLIC"
    INTERNAL = "INTERNAL"
    CONFIDENTIAL = "CONFIDENTIAL"
    RESTRICTED = "RESTRICTED"


class TemporalLabel(str, Enum):
    CURRENT = "CURRENT"
    HISTORICAL = "HISTORICAL"
    STALE = "STALE"
    MISMATCHED = "MISMATCHED"


class StateMechanism(str, Enum):
    WATERMARK = "watermark"
    CHECKPOINT = "checkpoint"
    BATCH_ID = "batch_id"
    KAFKA_OFFSET = "kafka_offset"
    DELTA_VERSION = "delta_version"
    CURSOR = "cursor"
    TRANSACTION_ID = "transaction_id"
    CONTROL_TABLE = "control_table"
    PARTITION_STATE = "partition_state"
    JOB_STATE = "job_state"
    NONE = "none"
    UNKNOWN = "unknown"


class StateStatus(str, Enum):
    """Five distinct statuses. UNAVAILABLE and UNKNOWN are never 'unchanged'."""

    NOT_APPLICABLE = "NOT_APPLICABLE"
    UNAVAILABLE = "UNAVAILABLE"
    UNKNOWN = "UNKNOWN"
    AVAILABLE_BUT_UNCHANGED = "AVAILABLE_BUT_UNCHANGED"
    AVAILABLE_AND_CHANGED = "AVAILABLE_AND_CHANGED"


class TaskType(str, Enum):
    INCREMENTAL_MERGE = "incremental_merge"
    APPEND = "append"
    OVERWRITE = "overwrite"
    FULL_REFRESH = "full_refresh"
    UPSERT = "upsert"
    STREAMING = "streaming"
    VALIDATION_ONLY = "validation_only"
    SNAPSHOT = "snapshot"


class WriteMode(str, Enum):
    NONE = "none"
    APPEND = "append"
    OVERWRITE = "overwrite"
    MERGE = "merge"
    UPSERT = "upsert"
    UNKNOWN = "unknown"


class TargetWrite(str, Enum):
    NONE_CONFIRMED = "NONE_CONFIRMED"
    COMMITTED = "COMMITTED"
    PARTIAL_CONFIRMED = "PARTIAL_CONFIRMED"
    PARTIAL_POSSIBLE = "PARTIAL_POSSIBLE"
    UNKNOWN = "UNKNOWN"


class ConcurrencyStatus(str, Enum):
    NONE_CONFIRMED = "NONE_CONFIRMED"
    OVERLAP_CONFIRMED = "OVERLAP_CONFIRMED"
    UNKNOWN = "UNKNOWN"


class FailureStage(str, Enum):
    PRE_WRITE = "PRE_WRITE"
    MID_WRITE = "MID_WRITE"
    POST_WRITE = "POST_WRITE"
    UNKNOWN = "UNKNOWN"


class DQGateFinding(str, Enum):
    NOT_APPLICABLE = "NOT_APPLICABLE"
    PASSED = "PASSED"
    FAILED = "FAILED"
    UNKNOWN = "UNKNOWN"


class RerunSafety(str, Enum):
    SAFE = "SAFE"
    SAFE_WITH_CONDITIONS = "SAFE_WITH_CONDITIONS"
    UNKNOWN = "UNKNOWN"
    UNSAFE = "UNSAFE"


class ConfidenceLevel(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class HypothesisStatus(str, Enum):
    OPEN = "OPEN"
    CONFIRMED = "CONFIRMED"
    REJECTED = "REJECTED"
    INCONCLUSIVE = "INCONCLUSIVE"


class ClaimKind(str, Enum):
    FACT = "FACT"
    INFERENCE = "INFERENCE"
    RECOMMENDATION = "RECOMMENDATION"


class ReadCapability(str, Enum):
    RUN_LOGS = "run_logs"
    RUN_HISTORY = "run_history"
    SCHEMA = "schema"
    ROW_COUNTS = "row_counts"
    DATA_QUALITY = "data_quality"
    LINEAGE = "lineage"
    STATE_TRACKING = "state_tracking"
    TRANSACTION_HISTORY = "transaction_history"
    CODE_CHANGES = "code_changes"
    INFRASTRUCTURE_EVENTS = "infrastructure_events"
    CONFIGURATION = "configuration"
    PERMISSIONS = "permissions"
    UPSTREAM_STATUS = "upstream_status"
    DOWNSTREAM_STATUS = "downstream_status"


class ActionCapability(str, Enum):
    RETRY_FAILED_TASK = "retry_failed_task"
    RETRY_FAILED_DAG_RUN = "retry_failed_dag_run"


class RemediationClass(str, Enum):
    AUTOMATABLE = "AUTOMATABLE"
    MANUAL_FIX_REQUIRED = "MANUAL_FIX_REQUIRED"
    NO_ACTION_REQUIRED = "NO_ACTION_REQUIRED"
    BLOCKED = "BLOCKED"


class ActionType(str, Enum):
    """Exactly two V1 actions (spec L2). Adding a third requires a spec change."""

    RETRY_FAILED_TASK = "RETRY_FAILED_TASK"
    RETRY_FAILED_DAG_RUN = "RETRY_FAILED_DAG_RUN"


class RecoveryScope(str, Enum):
    """V1 allows only these two scopes. DAG and PIPELINE scopes do not exist."""

    FAILED_TASK = "FAILED_TASK"
    FAILED_DAG_RUN = "FAILED_DAG_RUN"


class RiskLevel(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"


class ApprovalStatus(str, Enum):
    PENDING = "PENDING"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"


class ApprovalDecision(str, Enum):
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


class ExecutionStatus(str, Enum):
    NOT_EXECUTED = "NOT_EXECUTED"
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    UNCERTAIN = "UNCERTAIN"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    BLOCKED = "BLOCKED"


class VerificationStatus(str, Enum):
    NOT_VERIFIED = "NOT_VERIFIED"
    VERIFIED = "VERIFIED"
    RECOVERY_FAILED = "RECOVERY_FAILED"
    INCONCLUSIVE = "INCONCLUSIVE"


class VerificationDepth(str, Enum):
    STATE_ONLY = "STATE_ONLY"
    STATE_AND_DATA_CHECKS = "STATE_AND_DATA_CHECKS"


class PrincipalType(str, Enum):
    HUMAN = "HUMAN"
    SERVICE = "SERVICE"


class Role(str, Enum):
    VIEWER = "VIEWER"
    ENGINEER = "ENGINEER"
    APPROVER = "APPROVER"
    ADMIN = "ADMIN"


class LLMMode(str, Enum):
    LIVE = "LIVE"
    MOCK = "MOCK"


class ReportStatus(str, Enum):
    COMPLETE = "COMPLETE"
    INCOMPLETE_UNGROUNDED = "INCOMPLETE_UNGROUNDED"
    INSUFFICIENT_EVIDENCE = "INSUFFICIENT_EVIDENCE"


class IncidentState(str, Enum):
    DETECTED = "DETECTED"
    INVESTIGATING = "INVESTIGATING"
    DIAGNOSED = "DIAGNOSED"
    PLAN_PROPOSED = "PLAN_PROPOSED"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"
    POLICY_VALIDATING = "POLICY_VALIDATING"
    REVALIDATING = "REVALIDATING"
    EXECUTING = "EXECUTING"
    VERIFYING = "VERIFYING"
    EXECUTION_UNCERTAIN = "EXECUTION_UNCERTAIN"
    RECONCILING = "RECONCILING"
    RESOLVED = "RESOLVED"
    RE_INVESTIGATING = "RE_INVESTIGATING"
    ESCALATED = "ESCALATED"
    BLOCKED = "BLOCKED"
    NO_ACTION_REQUIRED = "NO_ACTION_REQUIRED"
    MANUAL_FIX_REQUIRED = "MANUAL_FIX_REQUIRED"
    AWAITING_FIX_CONFIRMATION = "AWAITING_FIX_CONFIRMATION"
    # SPEC Z4.1: a rerun is waiting for evidence that its cause cleared (read-only re-checks; nothing runs)
    AWAITING_CAUSE_CLEARED = "AWAITING_CAUSE_CLEARED"
    SUPERSEDED = "SUPERSEDED"  # replaced by a newer incident for the same failed run (Part N); terminal


class AuditEventType(str, Enum):
    # Hero-run sequence (spec Part R)
    FAILURE_RECEIVED = "FAILURE_RECEIVED"
    INCIDENT_CREATED = "INCIDENT_CREATED"
    EVIDENCE_COLLECTED = "EVIDENCE_COLLECTED"
    EVIDENCE_STORED = "EVIDENCE_STORED"  # content digests of newly stored evidence (tamper evidence)
    EVIDENCE_INTEGRITY_FAILED = "EVIDENCE_INTEGRITY_FAILED"  # stored evidence did not match its recorded digest
    INJECTION_SCAN_COMPLETED = "INJECTION_SCAN_COMPLETED"
    INVESTIGATION_COMPLETED = "INVESTIGATION_COMPLETED"
    ROOT_CAUSE_DETERMINED = "ROOT_CAUSE_DETERMINED"
    RERUN_SAFETY_COMPUTED = "RERUN_SAFETY_COMPUTED"
    REMEDIATION_CONFIDENCE_COMPUTED = "REMEDIATION_CONFIDENCE_COMPUTED"
    REMEDIATION_PROPOSED = "REMEDIATION_PROPOSED"
    APPROVAL_REQUESTED = "APPROVAL_REQUESTED"
    APPROVAL_GRANTED = "APPROVAL_GRANTED"
    POLICY_VALIDATED = "POLICY_VALIDATED"
    LIVE_STATE_REVALIDATED = "LIVE_STATE_REVALIDATED"
    EXECUTION_QUEUED = "EXECUTION_QUEUED"
    EXECUTION_DISPATCHED = "EXECUTION_DISPATCHED"
    VERIFICATION_STARTED = "VERIFICATION_STARTED"
    VERIFICATION_PASSED = "VERIFICATION_PASSED"
    INCIDENT_RESOLVED = "INCIDENT_RESOLVED"
    # Lifecycle and refusal events
    INCIDENT_STATE_CHANGED = "INCIDENT_STATE_CHANGED"
    PLAN_REVISED = "PLAN_REVISED"
    APPROVAL_RECORDED = "APPROVAL_RECORDED"  # one of several required approvals (HIGH risk)
    APPROVAL_REJECTED = "APPROVAL_REJECTED"
    APPROVAL_EXPIRED = "APPROVAL_EXPIRED"
    APPROVAL_CANCELLED = "APPROVAL_CANCELLED"
    APPROVAL_VOIDED = "APPROVAL_VOIDED"
    POLICY_BLOCKED = "POLICY_BLOCKED"
    REVALIDATION_BLOCKED = "REVALIDATION_BLOCKED"
    EXECUTION_BLOCKED = "EXECUTION_BLOCKED"
    EXECUTION_DRY_RUN = "EXECUTION_DRY_RUN"
    EXECUTION_UNCERTAIN = "EXECUTION_UNCERTAIN"
    EXECUTION_FAILED = "EXECUTION_FAILED"
    RECONCILIATION_STARTED = "RECONCILIATION_STARTED"
    RECONCILIATION_COMPLETED = "RECONCILIATION_COMPLETED"
    VERIFICATION_FAILED = "VERIFICATION_FAILED"
    VERIFICATION_INCONCLUSIVE = "VERIFICATION_INCONCLUSIVE"
    INCIDENT_ESCALATED = "INCIDENT_ESCALATED"
    INCIDENT_SUPERSEDED = "INCIDENT_SUPERSEDED"  # re-triage replaced an incident with no active plan (Part N)
    RETRIAGE_REFUSED = "RETRIAGE_REFUSED"  # re-triage refused: the incident chain reached MAX_HEALING_CYCLES
    FIX_APPLIED = "FIX_APPLIED"
    MANUAL_CLOSE = "MANUAL_CLOSE"
    HEALING_HALTED = "HEALING_HALTED"
    # SPEC F1: owner idempotency declarations
    IDEMPOTENCY_DECLARED = "IDEMPOTENCY_DECLARED"
    IDEMPOTENCY_RECONFIRMED = "IDEMPOTENCY_RECONFIRMED"
    IDEMPOTENCY_REVOKED = "IDEMPOTENCY_REVOKED"
    IDEMPOTENCY_DECLARATION_IGNORED = "IDEMPOTENCY_DECLARATION_IGNORED"
    PLAN_VOIDED_DECLARATION_CHANGED = "PLAN_VOIDED_DECLARATION_CHANGED"
    # SPEC L9a: declared check tasks
    CHECK_TASK_DECLARED = "CHECK_TASK_DECLARED"
    CHECK_TASK_RECONFIRMED = "CHECK_TASK_RECONFIRMED"
    CHECK_TASK_REVOKED = "CHECK_TASK_REVOKED"
    PLAN_VOIDED_REGISTRATION_CHANGED = "PLAN_VOIDED_REGISTRATION_CHANGED"  # I22: settings changed after diagnosis
    PIPELINE_REGISTERED = "PIPELINE_REGISTERED"
    SUSPICIOUS_REQUEST = "SUSPICIOUS_REQUEST"
    AUTH_FAILURE = "AUTH_FAILURE"
    LOGIN_SUCCEEDED = "LOGIN_SUCCEEDED"
    LOGOUT = "LOGOUT"
    PASSWORD_CHANGED = "PASSWORD_CHANGED"
    # Phase 7: guided fix (X6)
    AIRFLOW_CONNECTED = "AIRFLOW_CONNECTED"
    # SPEC B4: customer-owned credentials. Never a credential, reference value or fingerprint in the payload.
    WRITE_ACCESS_CHECKED = "WRITE_ACCESS_CHECKED"  # every write-access check attempt, refused or not
    AIRFLOW_CREDENTIALS_REPLACED = "AIRFLOW_CREDENTIALS_REPLACED"
    AIRFLOW_CREDENTIALS_REMOVED = "AIRFLOW_CREDENTIALS_REMOVED"
    PLAN_VOIDED_CREDENTIALS_CHANGED = "PLAN_VOIDED_CREDENTIALS_CHANGED"  # an unexecuted plan blocked by a change
    # SPEC L5, I25: approver lists and principal changes (never a password or token in the payload)
    APPROVERS_CHANGED = "APPROVERS_CHANGED"
    PRINCIPAL_CREATED = "PRINCIPAL_CREATED"
    PRINCIPAL_ROLES_CHANGED = "PRINCIPAL_ROLES_CHANGED"
    PRINCIPAL_DISABLED = "PRINCIPAL_DISABLED"
    PRINCIPAL_ENABLED = "PRINCIPAL_ENABLED"  # SPEC Part O: re-enabled; earlier sessions and tokens stay void
    PASSWORD_RESET = "PASSWORD_RESET"  # SPEC Part O: an ADMIN reset it; a one-time value, never in the payload
    LLM_CONSENT_CHANGED = "LLM_CONSENT_CHANGED"  # SPEC B3: who, which connection, on or off
    ACCOUNT_UNLOCKED = "ACCOUNT_UNLOCKED"  # SPEC Part M: lock cleared by the operator; never the password
    SIGN_IN_FLOOD = "SIGN_IN_FLOOD"  # SPEC Part M: the server-wide failed-sign-in limit tripped (count, window)
    DEPLOYMENT_BOUND = "DEPLOYMENT_BOUND"  # SPEC A8: the database is bound to this deployment's customer
    HEALING_SETUP_REQUESTED = "HEALING_SETUP_REQUESTED"  # SPEC Part Q: asked for healing; changes nothing
    # every read-credential check attempt (Connect, read replacement, Test), refused or not: who, action, connection,
    # result and a reason code; never a credential and never the raw input
    CONNECTION_CHECKED = "CONNECTION_CHECKED"
    RETENTION_PURGED = "RETENTION_PURGED"  # SPEC Part X: one --apply run of the retention purge
    CONNECTION_DELETED = "CONNECTION_DELETED"  # SPEC Part X: an ADMIN deleted a connection
    PLAN_VOIDED_CONNECTION_DELETED = "PLAN_VOIDED_CONNECTION_DELETED"  # its unexecuted plan was BLOCKED
    DIAGNOSE_REQUESTED = "DIAGNOSE_REQUESTED"
    SOLUTION_CARD_GENERATED = "SOLUTION_CARD_GENERATED"
    SOLUTION_CARD_SUPPRESSED_CODE = "SOLUTION_CARD_SUPPRESSED_CODE"
    FIX_APPLIED_ATTESTED = "FIX_APPLIED_ATTESTED"
    RECHECK_COMPLETED = "RECHECK_COMPLETED"
    CAUSE_RECHECK_COMPLETED = "CAUSE_RECHECK_COMPLETED"  # SPEC Z4.1: a read-only re-check while waiting
