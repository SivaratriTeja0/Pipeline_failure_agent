"""Deterministic extraction of rerun-safety inputs from evidence (never from LLM output).

Every fact defaults to UNKNOWN and only moves away from it on qualifying evidence; the id of
the evidence that established each fact is recorded.
"""

from pydantic import BaseModel, Field

from core.evidence.conventions import (
    CONCURRENCY,
    DQ_RESULT,
    MARKER_VALUES,
    TRIAGE_MARKERS,
    most_conservative_marker,
    parse_marker_values,
)
from core.models.enums import (
    ConcurrencyStatus,
    ContentKind,
    DQGateFinding,
    EvidenceCategory,
    FailureStage,
    Reliability,
    TargetWrite,
    TemporalLabel,
    WriteMode,
)
from core.models.evidence import EvidenceItem
from core.models.policy import TaskExecutionPolicy


class SafetyFacts(BaseModel):
    target_write: TargetWrite = TargetWrite.UNKNOWN
    failure_stage: FailureStage = FailureStage.UNKNOWN
    concurrency: ConcurrencyStatus = ConcurrencyStatus.UNKNOWN
    dq_gate: DQGateFinding = DQGateFinding.NOT_APPLICABLE
    sources: dict[str, str] = Field(default_factory=dict)


def _text(value: object) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        return "\n".join(_text(v) for v in value.values())
    if isinstance(value, list):
        return "\n".join(_text(v) for v in value)
    return ""


def _marker_values(item: EvidenceItem) -> dict[str, list[str]]:
    """Markers the adapter found in the full log; else those visible in the item's own text."""
    stored = item.metadata.get(TRIAGE_MARKERS)
    if isinstance(stored, dict):
        return {k: [v for v in vs if v in MARKER_VALUES[k]] for k, vs in stored.items()
                if k in MARKER_VALUES and isinstance(vs, list)}
    return parse_marker_values(_text(item.value))


def extract_safety_facts(
    evidence: list[EvidenceItem],
    policy: TaskExecutionPolicy,
    *,
    failed_attempt: int | None,
    dq_signal: bool,
) -> SafetyFacts:
    facts = SafetyFacts()
    current = [e for e in evidence if e.temporal_label is TemporalLabel.CURRENT]

    # A task that never writes cannot have written.
    if policy.write_mode is WriteMode.NONE:
        facts.target_write = TargetWrite.NONE_CONFIRMED
        facts.sources["target_write"] = "policy:write_mode=none"

    # Every marker value from every qualifying log is considered; conflicting values resolve to the most
    # conservative one (never simply the first or last seen).
    seen: dict[str, dict[str, str]] = {"target_write": {}, "failure_stage": {}}  # key -> value -> evidence id
    for item in current:
        if (item.category is not EvidenceCategory.LOG or item.reliability is not Reliability.HIGH
                or item.content_kind is not ContentKind.TEXT):
            continue
        if failed_attempt is not None and item.attempt_number not in (None, failed_attempt):
            continue
        for key, values in _marker_values(item).items():
            for value in values:
                seen[key].setdefault(value, item.evidence_id)
    target_write = most_conservative_marker("target_write", set(seen["target_write"]))
    if target_write is not None and "target_write" not in facts.sources:
        facts.target_write = TargetWrite(target_write.upper())
        facts.sources["target_write"] = seen["target_write"][target_write]
    failure_stage = most_conservative_marker("failure_stage", set(seen["failure_stage"]))
    if failure_stage is not None:
        facts.failure_stage = FailureStage(failure_stage.upper())
        facts.sources["failure_stage"] = seen["failure_stage"][failure_stage]

    for item in current:
        status = item.metadata.get(CONCURRENCY)
        if status in ("NONE_CONFIRMED", "OVERLAP_CONFIRMED"):
            observed = ConcurrencyStatus(status)
            # Any confirmed overlap wins over a 'none' reading.
            if facts.concurrency is not ConcurrencyStatus.OVERLAP_CONFIRMED:
                facts.concurrency = observed
                facts.sources["concurrency"] = item.evidence_id

    dq_items = [e for e in current if isinstance(e.metadata.get(DQ_RESULT), dict)]
    if dq_items:
        gate_failed = any(e.metadata[DQ_RESULT].get("gate_failed") is True for e in dq_items)
        facts.dq_gate = DQGateFinding.FAILED if gate_failed else DQGateFinding.PASSED
        facts.sources["dq_gate"] = dq_items[0].evidence_id
    elif dq_signal:
        facts.dq_gate = DQGateFinding.FAILED
        facts.sources["dq_gate"] = "preclassifier:DQ_GATE_FAILURE"
    return facts
