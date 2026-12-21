"""Phase 7 (guided fix) models: Airflow connections, onboarding answers, the Solution card and the
progress tracker.

Nothing here can execute anything. The Solution card is a read model: its only "action" is a label and
the URL of an existing, authenticated endpoint (approve / fix-applied / re-check). Action, scope, target
and the task list live only in the RemediationPlan and are rendered from it by code.
"""

from datetime import datetime
from enum import Enum
from typing import Literal

from pydantic import Field

from core.models.base import StrictModel
from core.models.enums import ConfidenceLevel, IncidentState, RemediationClass, RerunSafety
from core.models.reasoning import Claim

# --------------------------------------------------------------------------- Airflow connections


class AirflowConnectionView(StrictModel):
    """What the API may show about a stored connection. Never carries a credential."""

    connection_id: str = Field(pattern=r"^conn-[a-f0-9]{12}$")
    platform: str = Field(default="airflow", pattern=r"^[a-z][a-z0-9_]{1,31}$")  # SPEC Z3.2: which driver reads it
    name: str
    base_url: str
    api_version: str = "v1"
    environment: str
    read_auth: Literal["basic", "token", "env_reference"]
    write_configured: bool = False
    # SPEC B4: the server-generated credential version (new on every replacement or removal) and whether write
    # access is verified for the credentials as they are now. Never a credential or fingerprint.
    credential_version: int = 0
    write_access: Literal["verified", "not_verified", "none"] = "none"
    write_access_detail: str = ""
    llm_consent: bool = False  # SPEC B3: may this connection's incidents be sent to an LLM (HUMAN ADMIN; default off)
    created_by: str
    created_at: datetime
    demo: bool = False
    web_url: str | None = Field(default=None, description="where people open Airflow in a browser, when it differs "
                                                          "from base_url; only shown as links, never fetched")


class PlatformLink(StrictModel):
    """A link into the person's own orchestrator web UI, built by code from the incident's identifiers. It is for
    the person, who signs in there with their own account: the agent never opens it and it carries no credential."""

    key: str
    label: str
    url: str
    why: str


# --------------------------------------------------------------------------- onboarding questions


class TaskAnswers(StrictModel):
    """Ravi's answers for one task: only what the agent cannot read from Airflow. "dont_know" is always
    allowed and maps to unknown (which makes rerun safety UNKNOWN, i.e. never automatically re-run)."""

    writes: Literal["append", "overwrite", "upsert", "merge", "none", "dont_know"]
    repeat_safe: Literal["yes", "no", "dont_know"]
    state: Literal["watermark", "checkpoint", "none", "dont_know"]
    overlap: Literal["allowed", "not_allowed", "dont_know"]


# --------------------------------------------------------------------------- solution card


class FixType(str, Enum):
    AUTO_RETRY = "AUTO_RETRY"            # AUTOMATABLE: Accept & fix (existing approval path)
    GUIDED_MANUAL = "GUIDED_MANUAL"      # a human changes something, then "I applied the fix"
    NO_ACTION = "NO_ACTION"              # nothing is broken
    BLOCKED = "BLOCKED"                  # a rerun is unsafe or unprovable
    UNKNOWN = "UNKNOWN"                  # evidence insufficient for a fix


SUGGESTION_LABEL = "AI-generated: review before applying"


class SuggestedChange(StrictModel):
    kind: Literal["code", "config", "instruction"]
    language: str | None = Field(default=None, max_length=32)
    text: str = Field(min_length=1, max_length=4000)
    label: Literal["AI-generated: review before applying"] = SUGGESTION_LABEL


class PrimaryAction(StrictModel):
    """A label and an existing authenticated endpoint. Carries no plan fields."""

    label: str
    method: Literal["POST"] = "POST"
    endpoint: str


class FailingCode(StrictModel):
    """SPEC Part H: where the error occurred in the DAG file. Written by code from the adapter's reading, never by the
    LLM; ``code`` is untrusted text and is only ever shown as inert plain text."""

    title: str = "Where the error occurred"
    status: str                       # EXCERPT | NOT_IN_DAG_FILE | UNAVAILABLE
    file_name: str
    line: int | None = None
    first_line: int | None = None
    label: str
    note: str
    code: str | None = None
    evidence_id: str


class SolutionCard(StrictModel):
    incident_id: str
    investigation_cycle: int
    remediation_id: str | None = None
    headline: str
    plain_cause: Claim
    fix_type: FixType
    steps: list[Claim] = Field(default_factory=list)
    suggested_change: SuggestedChange | None = None
    suggested_change_suppressed: str | None = Field(default=None, description="why no change is shown")
    what_happens_if_accepted: str
    what_the_agent_will_not_do: list[str]
    risks: list[str] = Field(default_factory=list)
    root_cause_confidence: ConfidenceLevel
    remediation_confidence: ConfidenceLevel
    rerun_safety: RerunSafety
    remediation_class: RemediationClass
    verification_caveat: str
    primary_action: PrimaryAction | None = None
    failing_code: FailingCode | None = None
    llm_written: list[str] = Field(default_factory=list, description="fields whose text came from the LLM")
    limitations: list[str] = Field(default_factory=list)
    created_at: datetime
    # SPEC Z4.1: what the incident is waiting for while in AWAITING_CAUSE_CLEARED (code-written), else None
    waiting_for: str | None = None


# --------------------------------------------------------------------------- progress tracker


class StageStatus(str, Enum):
    DONE = "done"
    CURRENT = "current"
    PENDING = "pending"
    SKIPPED = "skipped"
    FAILED = "failed"


class ProgressStage(StrictModel):
    key: Literal["diagnosed", "solution_ready", "accepted", "fixing", "verifying", "healthy"]
    label: str
    status: StageStatus
    at: datetime | None = None
    detail: str = ""


class ProgressOutcome(StrictModel):
    """Plain-language explanation of where the incident stands and what the person can do next."""

    title: str
    what_happened: str
    what_you_can_do: str
    tone: Literal["ok", "info", "warn", "bad"]


class Progress(StrictModel):
    incident_id: str
    incident_state: IncidentState
    stages: list[ProgressStage]
    outcome: ProgressOutcome
    healthy: bool
    active: bool = Field(description="True while the UI should keep polling")
    verification_caveat: str
    dry_run: bool = Field(default=False, description="The plan ran in DRY_RUN: nothing was sent to Airflow")
    healing_off: bool = Field(default=False, description="Blocked only because healing is switched off")


# --------------------------------------------------------------------------- LLM draft (untrusted prose)


class DraftClaim(StrictModel):
    text: str = Field(min_length=1, max_length=1000)
    evidence_ids: list[str] = Field(default_factory=list, max_length=20)


class DraftChange(StrictModel):
    kind: Literal["code", "config", "instruction"]
    language: str | None = Field(default=None, max_length=32)
    text: str = Field(min_length=1, max_length=4000)


class SolutionDraft(StrictModel):
    """What the LLM may write for a Solution card: prose only. Unknown fields are rejected, so a draft that
    tries to set an action, scope, target, task list or approval fails validation and is discarded."""

    headline: str = Field(min_length=1, max_length=160)
    plain_cause: DraftClaim
    steps: list[DraftClaim] = Field(default_factory=list, max_length=8)
    suggested_change: DraftChange | None = None
    risks: list[str] = Field(default_factory=list, max_length=5)
