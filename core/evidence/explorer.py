"""The Evidence Explorer view (display only): which question each evidence item answers, how far to trust it, what
was excluded or could not be checked, and what happened after the fix.

Grouping is deterministic: it reads only an item's category, normalized signal, metadata keys set by adapter code, and
the plan's fields, never the text of a description or value (which is untrusted). An item may answer several questions;
every item answers at least one ("Everything else" catches the rest), and "All evidence" lists them all.

"Cited as support" comes only from the evidence ids of actual claims: the report's claims, each plan's rationale, and
the Solution card's cause and steps. Raw values are returned as data; the UI renders them inertly (never as HTML).
"""

from collections.abc import Iterable
from typing import Any

from pydantic import BaseModel, Field

from core.evidence.conventions import (
    BASIS_INFERRED,
    CAUSE_CLEARED_CANDIDATE,
    CONCURRENCY,
    DECLARED_DEPENDENCY,
    DURATION_READING,
    TRIAGE_MARKERS,
    cause_cleared_basis,
)
from core.evidence.integrity import IntegrityStatus
from core.evidence.dag_code import DAG_CODE, DagCodeInfo
from core.models.enums import EvidenceCategory as EC
from core.models.enums import ContentKind, ExecutionStatus, IncidentState, TemporalLabel
from core.models.evidence import EvidenceItem
from core.models.guided import SolutionCard
from core.models.reasoning import Claim
from core.models.remediation import RemediationPlan
from core.models.report import UniversalTriageReport
from core.remediation.progress import STATE_ONLY_CAVEAT

GROUPS: list[tuple[str, str]] = [
    ("what_failed", "What failed?"),
    ("dag_code", "Where in the DAG file did it fail?"),
    ("did_it_write", "Did it write anything before failing?"),
    ("cause_cleared", "Has the cause cleared?"),
    ("rerun_safe", "Is a re-run safe now?"),
    ("upstream_downstream", "What happened upstream and downstream?"),
    ("history_timing", "How did earlier runs, and this run's timing, look?"),
    ("config_code_access", "What do configuration, code and access show?"),
    ("platform_resources", "What do the platform and its resources show?"),
    ("other", "Everything else"),
]

MARKER_LABEL = "reported by the task itself, not verified"
_FAILURE_CATEGORIES = {EC.LOG, EC.ERROR, EC.STACK_TRACE}
_WRITE_CATEGORIES = {EC.TRANSACTION, EC.ROW_COUNT, EC.DATA_QUALITY}
_NEIGHBOUR_CATEGORIES = {EC.UPSTREAM, EC.DOWNSTREAM, EC.LINEAGE}
_CONFIG_CATEGORIES = {EC.CONFIGURATION, EC.SCHEMA, EC.CODE_CHANGE, EC.PERMISSION}
_PLATFORM_CATEGORIES = {EC.INFRASTRUCTURE, EC.NETWORK, EC.RESOURCE}
_READ_FROM = {"get_run_output": "task log", "get_run_history": "run history", "get_task_state": "task state",
              "get_pipeline_state": "run state", "get_upstream_status": "upstream tasks",
              "get_downstream_status": "downstream tasks", "get_configuration": "configuration"}
_FRESHNESS = {"STALE": "it is older than the freshness window for this failure",
              "UNRELATED_RUN": "it comes from an unrelated run"}
_CAPABILITY_REASON = {"UNAVAILABLE": "the platform does not offer this read, so it was never checked",
                      "ERROR": "the read was attempted and failed; nothing was assumed in its place"}


class GroupView(BaseModel):
    key: str
    question: str
    evidence_ids: list[str] = Field(default_factory=list)


class ItemView(BaseModel):
    evidence_id: str
    category: str
    description: str
    read_from: str
    collected_at: str
    investigation_cycle: int
    attempt_number: int | None = None
    reliability: str
    temporal_label: str
    normalized_signal: str | None = None
    is_marker: bool = False
    basis: str | None = None                       # DIRECT / INFERRED, for cause-cleared items only
    labels: list[str] = Field(default_factory=list)
    cited_as_support: list[str] = Field(default_factory=list)
    excluded_reason: str | None = None
    integrity: str
    flagged: bool = False
    content_kind: str = "TEXT"                     # DAG_CODE_EXCERPT: shown as code, apart from logs (Part H)
    value: Any = None                              # raw, as data; rendered inertly
    provenance: dict[str, Any] = Field(default_factory=dict)


class CouldNotCheck(BaseModel):
    kind: str                                      # capability | missing | excluded | integrity
    what: str
    reason: str
    evidence_id: str | None = None


class AfterFix(BaseModel):
    remediation_id: str
    execution_status: str
    verification_status: str
    verification_depth: str
    readings: dict[str, Any] = Field(default_factory=dict)
    caveat: str = STATE_ONLY_CAVEAT


class EvidenceView(BaseModel):
    incident_id: str
    state: str
    supersedes: str | None = None
    superseded_by: str | None = None
    note: str | None = None
    collected_from: str | None = None
    collected_to: str | None = None
    groups: list[GroupView]
    items: list[ItemView]
    couldnt_check: list[CouldNotCheck] = Field(default_factory=list)
    after_fix: AfterFix | None = None


def _cleared_ids(plans: Iterable[RemediationPlan]) -> set[str]:
    return {i for p in plans for i in p.cause_cleared_evidence_ids}


def group_ids(evidence: list[EvidenceItem], plans: Iterable[RemediationPlan]) -> dict[str, list[str]]:
    """Deterministic grouping from category, normalized signal, adapter-set metadata keys and plan fields only."""
    cleared = _cleared_ids(plans)
    out: dict[str, list[str]] = {key: [] for key, _ in GROUPS}
    for e in evidence:
        if e.content_kind is ContentKind.DAG_CODE_EXCERPT:  # SPEC Part H: DAG code, grouped apart from logs
            out["dag_code"].append(e.evidence_id)
            continue
        meta = e.metadata
        marker = isinstance(meta.get(TRIAGE_MARKERS), dict)
        rules = {
            "what_failed": e.category in _FAILURE_CATEGORIES or bool(e.normalized_signal),
            "did_it_write": marker or e.category in _WRITE_CATEGORIES,
            "cause_cleared": meta.get(CAUSE_CLEARED_CANDIDATE) is True or e.evidence_id in cleared,
            "rerun_safe": marker or e.category is EC.STATE or CONCURRENCY in meta,
            "upstream_downstream": e.category in _NEIGHBOUR_CATEGORIES or DECLARED_DEPENDENCY in meta,
            "history_timing": e.category is EC.RUN_HISTORY or DURATION_READING in meta,
            "config_code_access": e.category in _CONFIG_CATEGORIES,
            "platform_resources": e.category in _PLATFORM_CATEGORIES,
        }
        for key, hit in rules.items():
            if hit:
                out[key].append(e.evidence_id)
        if not any(rules.values()):
            out["other"].append(e.evidence_id)
    return out


def _read_from(e: EvidenceItem) -> str:
    if e.metadata.get("user_provided"):
        who = e.metadata.get("uploaded_by") or "a person"
        return f"Uploaded by {who}" + (f", attempt {e.attempt_number}" if e.attempt_number else "")
    platform = e.provenance.adapter.replace("_", " ").title()  # the adapter's own name; no platform branching (B2)
    what = _READ_FROM.get(e.provenance.tool) or e.provenance.tool.removeprefix("get_").replace("_", " ")
    return f"{platform} {what}" + (f", try {e.attempt_number}" if e.attempt_number and what == "task log" else "")


def _excluded_reason(e: EvidenceItem, report: UniversalTriageReport) -> str | None:
    if e.temporal_label not in (TemporalLabel.STALE, TemporalLabel.MISMATCHED):
        return None
    issues = e.metadata.get("freshness_issues") or []
    reasons = []
    for issue in issues:
        if issue == "MISMATCHED_ATTEMPT":
            reasons.append(f"it was collected for attempt {e.attempt_number}, not the failed attempt "
                           f"{report.attempt_number}")
        elif issue == "MISMATCHED_EXECUTION":
            reasons.append(f"it was collected for run {e.execution_id}, not run {report.execution_id}")
        elif issue in _FRESHNESS:
            reasons.append(_FRESHNESS[issue])
    reasons = reasons or [f"it is labelled {e.temporal_label.value}"]
    return "not used for confidence: " + "; ".join(reasons)


def _claims(report: UniversalTriageReport, plans: Iterable[RemediationPlan],
            card: SolutionCard | None) -> list[tuple[str, Claim]]:
    claims: list[tuple[str, Claim]] = [("root cause", report.root_cause), ("primary failure", report.primary_failure),
                                       ("suggested fix", report.suggested_fix.claim)]
    claims += [(f"contributing cause {n}", c) for n, c in enumerate(report.contributing_causes, start=1)]
    claims += [(f"downstream symptom {n}", c) for n, c in enumerate(report.downstream_symptoms, start=1)]
    claims += [(f"plan v{p.plan_version} rationale", p.reason) for p in plans]
    if card is not None:
        claims.append(("Solution card cause", card.plain_cause))
        claims += [(f"Solution card step {n}", s) for n, s in enumerate(card.steps, start=1)]
    return claims


def _after_fix(plans: list[RemediationPlan]) -> AfterFix | None:
    done = [p for p in plans if p.executed or p.execution_status in (ExecutionStatus.SUCCESS, ExecutionStatus.FAILED,
                                                                     ExecutionStatus.UNCERTAIN)]
    if not done:
        return None
    plan = max(done, key=lambda p: (p.investigation_cycle, p.plan_version))
    return AfterFix(remediation_id=plan.remediation_id, execution_status=plan.execution_status.value,
                    verification_status=plan.verification_status.value,
                    verification_depth=plan.verification_depth.value,
                    readings=dict(plan.verification_result or {}))


def build_evidence_view(*, report: UniversalTriageReport, evidence: list[EvidenceItem],
                        integrity: dict[str, IntegrityStatus], plans: list[RemediationPlan],
                        card: SolutionCard | None, state: IncidentState, supersedes: str | None = None,
                        superseded_by: str | None = None) -> EvidenceView:
    groups = group_ids(evidence, plans)
    cited: dict[str, list[str]] = {}
    for label, claim in _claims(report, plans, card):
        for eid in claim.evidence_ids:
            entry = f"cited as support: {label}"
            if entry not in cited.setdefault(eid, []):
                cited[eid].append(entry)
    cleared = set(groups["cause_cleared"])
    items: list[ItemView] = []
    couldnt: list[CouldNotCheck] = []
    for e in evidence:
        labels: list[str] = []
        marker = isinstance(e.metadata.get(TRIAGE_MARKERS), dict)
        if marker:
            labels.append(MARKER_LABEL)
        basis = None
        if e.evidence_id in cleared:
            basis = cause_cleared_basis(e.metadata)
            labels.append("INFERRED: seen on other work sharing a resource; fix confidence capped at MEDIUM"
                          if basis == BASIS_INFERRED else "DIRECT: seen on the failed task or its exact dependency")
        if e.metadata.get("user_provided"):
            labels.append("user-provided (MEDIUM reliability, not proof)")
        if e.content_kind is ContentKind.DAG_CODE_EXCERPT and isinstance(e.metadata.get(DAG_CODE), dict):
            labels.append(f"DAG code: {DagCodeInfo.model_validate(e.metadata[DAG_CODE]).label}")
        excluded = _excluded_reason(e, report)
        if excluded:
            labels.append(f"excluded from confidence ({e.temporal_label.value})")
            couldnt.append(CouldNotCheck(kind="excluded", what=e.description, reason=excluded,
                                         evidence_id=e.evidence_id))
        provenance = e.provenance.model_dump(mode="json")
        status = integrity.get(e.evidence_id, IntegrityStatus.NOT_RECORDED)
        flagged = status is not IntegrityStatus.OK
        if flagged:
            why = ("failed its integrity check: changed after it was collected" if status is IntegrityStatus.MISMATCH
                   else "text removed by retention; the digest it kept matches the one recorded"
                   if status is IntegrityStatus.PURGED
                   else "integrity not recorded (stored before digests existed)")
            labels.append(why)
            couldnt.append(CouldNotCheck(kind="integrity", what=e.description, reason=why, evidence_id=e.evidence_id))
        items.append(ItemView(
            evidence_id=e.evidence_id, category=e.category.value, description=e.description, read_from=_read_from(e),
            collected_at=provenance["collected_at"], investigation_cycle=e.provenance.investigation_cycle,
            attempt_number=e.attempt_number, reliability=e.reliability.value, temporal_label=e.temporal_label.value,
            normalized_signal=e.normalized_signal, is_marker=marker, basis=basis, labels=labels,
            cited_as_support=cited.get(e.evidence_id, []), excluded_reason=excluded, integrity=status.value,
            flagged=flagged, content_kind=e.content_kind.value, value=e.value, provenance=provenance))
    for capability, status in sorted(report.capability_status.items()):
        if status != "AVAILABLE":
            couldnt.append(CouldNotCheck(kind="capability", what=f"capability {capability}",
                                         reason=_CAPABILITY_REASON.get(status, f"status {status}")))
    couldnt += [CouldNotCheck(kind="missing", what=m, reason="the investigation needed it but could not get it")
                for m in report.missing_evidence]
    times = sorted(i.collected_at for i in items)  # the same serialised form as each item's provenance
    note = (f"Superseded by {superseded_by}: a re-triage collected fresh evidence there. This incident's evidence was "
            "not acted on." if superseded_by else None)
    return EvidenceView(
        incident_id=report.incident_id, state=state.value, supersedes=supersedes, superseded_by=superseded_by,
        note=note, collected_from=times[0] if times else None, collected_to=times[-1] if times else None,
        groups=[GroupView(key=k, question=q, evidence_ids=groups[k]) for k, q in GROUPS], items=items,
        couldnt_check=couldnt, after_fix=_after_fix(plans))

