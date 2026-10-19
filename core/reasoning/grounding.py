"""Grounding validator: FACT/INFERENCE claims may cite only collected EvidenceItems.

A report may be COMPLETE only if every claim is grounded. Citations of unknown ids (e.g.
hypothesis ids or invented ids), MISMATCHED evidence, or wrong evidence categories fail.
"""

from collections.abc import Iterable

from pydantic import BaseModel, Field

from core.models.enums import ClaimKind, ContentKind, ReportStatus, TemporalLabel
from core.models.evidence import EvidenceItem
from core.models.reasoning import Claim


class GroundingIssue(BaseModel):
    claim_id: str
    problem: str


class GroundingResult(BaseModel):
    grounded: bool
    issues: list[GroundingIssue] = Field(default_factory=list)

    def report_status(self) -> ReportStatus:
        return ReportStatus.COMPLETE if self.grounded else ReportStatus.INCOMPLETE_UNGROUNDED


def validate_grounding(claims: Iterable[Claim], evidence: Iterable[EvidenceItem]) -> GroundingResult:
    by_id = {e.evidence_id: e for e in evidence}
    issues: list[GroundingIssue] = []
    for claim in claims:
        if claim.kind is ClaimKind.RECOMMENDATION and not claim.evidence_ids:
            continue
        if claim.kind in (ClaimKind.FACT, ClaimKind.INFERENCE) and not claim.evidence_ids:
            issues.append(GroundingIssue(claim_id=claim.claim_id, problem="no evidence cited"))
            continue
        cited_categories = set()
        text_cited = False
        for eid in claim.evidence_ids:
            item = by_id.get(eid)
            if item is None:
                issues.append(GroundingIssue(claim_id=claim.claim_id, problem=f"unknown evidence id {eid!r}"))
                continue
            if item.temporal_label is TemporalLabel.MISMATCHED:
                issues.append(
                    GroundingIssue(claim_id=claim.claim_id, problem=f"evidence {eid!r} is MISMATCHED")
                )
            # SPEC Part H: a DAG-file excerpt may support a claim but never backs a category (it is not a log or a
            # traceback) and never grounds a claim on its own.
            if item.content_kind is ContentKind.TEXT:
                cited_categories.add(item.category)
                text_cited = True
        if claim.kind in (ClaimKind.FACT, ClaimKind.INFERENCE) and claim.evidence_ids and not text_cited \
                and all(eid in by_id for eid in claim.evidence_ids):
            issues.append(GroundingIssue(claim_id=claim.claim_id,
                                         problem="a DAG-file excerpt alone cannot ground a claim"))
        for category in claim.evidence_categories:
            if category not in cited_categories:
                issues.append(
                    GroundingIssue(
                        claim_id=claim.claim_id,
                        problem=f"declared category {category.value} not backed by cited evidence",
                    )
                )
    return GroundingResult(grounded=not issues, issues=issues)
