"""Deterministic remediation confidence (spec L4), separate from diagnostic confidence.

HIGH:   diagnostic HIGH; rerun_safety SAFE; a HIGH-reliability CURRENT cause-cleared item whose basis is
        DIRECT (SPEC L1: an INFERRED, missing or unrecognised basis caps the item at MEDIUM) and that is not a
        later run confirming a manual fix (SPEC L10: capped at MEDIUM);
        same action not previously failed; no unavailable capability that would have tested
        whether the cause cleared.
MEDIUM: diagnostic >= MEDIUM; rerun_safety in {SAFE, SAFE_WITH_CONDITIONS}; cause-cleared
        evidence present with reliability >= MEDIUM; same action not previously failed.
LOW:    everything else. Only MEDIUM or HIGH may yield an AUTOMATABLE plan.
"""

from pydantic import BaseModel

from core.evidence.conventions import BASIS_DIRECT, LATER_TASK_RUNS, cause_cleared_basis
from core.models.enums import ConfidenceLevel, Reliability, RerunSafety, TemporalLabel
from core.models.evidence import EvidenceItem
from core.models.reasoning import BasisCondition
from core.reasoning.levels import apply_llm_ceiling, at_least, reliability_at_least_medium


class RemediationConfidenceResult(BaseModel):
    level: ConfidenceLevel
    deterministic_level: ConfidenceLevel
    basis: list[BasisCondition]

    @property
    def permits_automation(self) -> bool:
        return self.level is not ConfidenceLevel.LOW


def compute_remediation_confidence(
    *,
    diagnostic_confidence: ConfidenceLevel,
    rerun_safety: RerunSafety,
    cause_cleared_items: list[EvidenceItem],
    same_action_previously_failed: bool,
    cause_cleared_test_capability_unavailable: bool,
    llm_suggested: ConfidenceLevel | None = None,
    rests_on_declaration: bool = False,
) -> RemediationConfidenceResult:
    usable = [e for e in cause_cleared_items if e.temporal_label is not TemporalLabel.MISMATCHED]
    # The cap is applied here, not trusted from the adapter: an INFERRED item never counts as HIGH.
    inferred = sorted(e.evidence_id for e in usable if cause_cleared_basis(e.metadata) != BASIS_DIRECT)
    # SPEC L10: a later run confirms a fix in another interval, not the failed one, so it is capped at MEDIUM too.
    later_run = sorted(e.evidence_id for e in usable if LATER_TASK_RUNS in e.metadata)
    high_current = [
        e for e in usable if e.reliability is Reliability.HIGH and e.temporal_label is TemporalLabel.CURRENT
        and e.evidence_id not in inferred and e.evidence_id not in later_run
    ]
    medium_plus = [e for e in usable if reliability_at_least_medium(e.reliability)]

    basis = [
        BasisCondition(name="diagnostic_high", passed=diagnostic_confidence is ConfidenceLevel.HIGH),
        BasisCondition(
            name="diagnostic_at_least_medium",
            passed=at_least(diagnostic_confidence, ConfidenceLevel.MEDIUM),
            detail=diagnostic_confidence.value,
        ),
        BasisCondition(name="rerun_safety_safe", passed=rerun_safety is RerunSafety.SAFE),
        BasisCondition(
            name="rerun_safety_permits",
            passed=rerun_safety in (RerunSafety.SAFE, RerunSafety.SAFE_WITH_CONDITIONS),
            detail=rerun_safety.value,
        ),
        BasisCondition(name="cause_cleared_high_current", passed=bool(high_current),
                       detail="needs a HIGH, CURRENT, DIRECT cause-cleared item"),
        BasisCondition(name="cause_cleared_medium_or_better", passed=bool(medium_plus)),
        BasisCondition(name="action_not_previously_failed", passed=not same_action_previously_failed),
        BasisCondition(
            name="cause_clear_testable", passed=not cause_cleared_test_capability_unavailable
        ),
    ]
    if inferred:
        basis.append(BasisCondition(name="inferred_basis_capped", passed=False,
                                    detail=f"INFERRED cause-cleared evidence capped at MEDIUM: {', '.join(inferred)}"))
    if later_run:
        basis.append(BasisCondition(name="later_run_capped", passed=False,
                                    detail="a later run confirms the fix, not the original interval; capped at "
                                           f"MEDIUM: {', '.join(later_run)}"))
    if rests_on_declaration:
        # SPEC F1/L4: rerun safety that rests on an owner declaration never yields HIGH
        basis.append(BasisCondition(name="declaration_capped", passed=False,
                                    detail="rerun safety rests on an owner idempotency declaration; capped at MEDIUM"))
    p = {b.name: b.passed for b in basis}

    if not rests_on_declaration and all(
        p[n]
        for n in (
            "diagnostic_high",
            "rerun_safety_safe",
            "cause_cleared_high_current",
            "action_not_previously_failed",
            "cause_clear_testable",
        )
    ):
        level = ConfidenceLevel.HIGH
    elif all(
        p[n]
        for n in (
            "diagnostic_at_least_medium",
            "rerun_safety_permits",
            "cause_cleared_medium_or_better",
            "action_not_previously_failed",
        )
    ):
        level = ConfidenceLevel.MEDIUM
    else:
        level = ConfidenceLevel.LOW

    final = apply_llm_ceiling(level, llm_suggested)
    if final is not level:
        basis.append(BasisCondition(name="llm_lowered", passed=True, detail=f"{level.value}->{final.value}"))
    return RemediationConfidenceResult(level=final, deterministic_level=level, basis=basis)
