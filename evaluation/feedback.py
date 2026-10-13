"""Measured accuracy from human feedback on real incidents, and look-up of similar past incidents.

The offline evaluator replays scripted scenarios, which validates plumbing but (under the MOCK LLM) not
diagnostic accuracy. Feedback that engineers leave on real incidents (CONFIRMED / PARTIALLY_CORRECT /
INCORRECT) is the ground truth this module scores, split by ``llm_mode`` so MOCK and LIVE results are
never mixed.

Similar past incidents are a reading aid for the engineer only. They are never evidence: nothing here is
fed to the investigation, confidence, rerun-safety or remediation logic (spec Rule 4).
"""

from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from typing import Any

from pydantic import BaseModel, Field

LABELS = ("CONFIRMED", "PARTIALLY_CORRECT", "INCORRECT")
SIMILAR_LIMIT = 5


def _ratio(numerator: int, denominator: int) -> float | None:
    return round(numerator / denominator, 3) if denominator else None


class AccuracySlice(BaseModel):
    labelled: int = 0
    confirmed: int = 0
    partially_correct: int = 0
    incorrect: int = 0
    accuracy: float | None = Field(default=None, description="CONFIRMED / labelled")
    accuracy_incl_partial: float | None = Field(default=None, description="(CONFIRMED + PARTIALLY_CORRECT) / labelled")


class ModeAccuracy(AccuracySlice):
    llm_mode: str
    incidents: int = 0
    coverage: float | None = Field(default=None, description="labelled / incidents")
    high_confidence_labelled: int = 0
    overconfidence_rate: float | None = Field(
        default=None, description="share of HIGH-confidence diagnoses that engineers marked INCORRECT")
    by_category: dict[str, AccuracySlice] = Field(default_factory=dict)
    by_confidence: dict[str, AccuracySlice] = Field(default_factory=dict)


class FeedbackAccuracy(BaseModel):
    incidents: int
    labelled: int
    modes: list[ModeAccuracy]
    caveat: str = ("Measured from engineer feedback on real incidents. MOCK rows reflect the scripted mock LLM, "
                   "not a real model; only LIVE rows measure diagnostic accuracy. Small samples are noisy.")


def _slice(counts: Counter[str]) -> AccuracySlice:
    labelled = sum(counts[label] for label in LABELS)
    return AccuracySlice(labelled=labelled, confirmed=counts["CONFIRMED"],
                         partially_correct=counts["PARTIALLY_CORRECT"], incorrect=counts["INCORRECT"],
                         accuracy=_ratio(counts["CONFIRMED"], labelled),
                         accuracy_incl_partial=_ratio(counts["CONFIRMED"] + counts["PARTIALLY_CORRECT"], labelled))


def feedback_accuracy(reports: Iterable[Mapping[str, Any]]) -> FeedbackAccuracy:
    """Score the latest report of each incident against its feedback_status, per llm_mode."""
    totals: Counter[str] = Counter()
    overall: dict[str, Counter[str]] = defaultdict(Counter)
    by_category: dict[str, dict[str, Counter[str]]] = defaultdict(lambda: defaultdict(Counter))
    by_confidence: dict[str, dict[str, Counter[str]]] = defaultdict(lambda: defaultdict(Counter))
    for report in reports:
        mode = str(report.get("llm_mode") or "UNKNOWN")
        totals[mode] += 1
        label = report.get("feedback_status")
        if label not in LABELS:
            continue
        overall[mode][label] += 1
        by_category[mode][str(report.get("failure_category") or "UNKNOWN")][label] += 1
        by_confidence[mode][str(report.get("confidence") or "UNKNOWN")][label] += 1
    modes = []
    for mode in sorted(totals):
        base = _slice(overall[mode])
        high = by_confidence[mode].get("HIGH", Counter())
        high_labelled = sum(high[label] for label in LABELS)
        modes.append(ModeAccuracy(
            **base.model_dump(), llm_mode=mode, incidents=totals[mode], coverage=_ratio(base.labelled, totals[mode]),
            high_confidence_labelled=high_labelled, overconfidence_rate=_ratio(high["INCORRECT"], high_labelled),
            by_category={k: _slice(v) for k, v in sorted(by_category[mode].items())},
            by_confidence={k: _slice(v) for k, v in sorted(by_confidence[mode].items())}))
    return FeedbackAccuracy(incidents=sum(totals.values()), labelled=sum(m.labelled for m in modes), modes=modes)


class SimilarIncident(BaseModel):
    incident_id: str
    pipeline_id: str
    task_id: str | None
    failure_category: str
    failure_subcategory: str | None
    remediation_class: str
    incident_state: str | None
    created_at: str | None
    feedback_status: str | None
    actual_root_cause: str | None
    match: list[str] = Field(description="why it matched: same_task, same_pipeline, same_category, same_subcategory")
    score: int
    dry_run_complete: bool = Field(default=False, description="it ended only because a DRY_RUN finished: nothing "
                                   "was sent to Airflow (core/remediation/outcome.py)")
    verified_fix: bool = Field(default=False, description="resolved by an executed retry that was verified; never "
                               "true for a dry run")


def similar_incidents(target: Mapping[str, Any], reports: Iterable[Mapping[str, Any]],
                      limit: int = SIMILAR_LIMIT) -> list[SimilarIncident]:
    """Past incidents resembling ``target``, best first. Human-labelled ones rank above unlabelled ones.

    A match needs the same failure category, or the same pipeline and task. This is a reference list for the
    engineer, never evidence for the investigation.
    """
    out = []
    for report in reports:
        if report.get("incident_id") == target.get("incident_id"):
            continue
        reasons, score = [], 0
        same_pipeline = report.get("pipeline_id") == target.get("pipeline_id")
        same_task = same_pipeline and report.get("task_id") == target.get("task_id")
        same_category = report.get("failure_category") == target.get("failure_category")
        if not (same_category or same_task):
            continue
        if same_task:
            reasons.append("same_task")
            score += 4
        elif same_pipeline:
            reasons.append("same_pipeline")
            score += 1
        if same_category:
            reasons.append("same_category")
            score += 3
            if report.get("failure_subcategory") and report.get("failure_subcategory") == target.get(
                    "failure_subcategory"):
                reasons.append("same_subcategory")
                score += 2
        if report.get("feedback_status") in LABELS:
            score += 1
        dry_run = report.get("dry_run_complete") is True
        out.append(SimilarIncident(
            incident_id=str(report["incident_id"]), pipeline_id=str(report.get("pipeline_id")),
            task_id=report.get("task_id"), failure_category=str(report.get("failure_category")),
            failure_subcategory=report.get("failure_subcategory"),
            remediation_class=str(report.get("remediation_class")), incident_state=report.get("incident_state"),
            created_at=report.get("created_at"), feedback_status=report.get("feedback_status"),
            actual_root_cause=report.get("actual_root_cause"), match=reasons, score=score, dry_run_complete=dry_run,
            verified_fix=not dry_run and report.get("incident_state") == "RESOLVED"
            and report.get("verification_status") == "VERIFIED"))
    out.sort(key=lambda s: (s.score, s.created_at or ""), reverse=True)
    return out[:limit]
