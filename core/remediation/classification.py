"""Deterministic remediation classification and cause-cleared check (spec L1)."""

from datetime import datetime

from pydantic import BaseModel, Field

from core.evidence.conventions import (
    BASIS_DIRECT,
    CAUSE_CLEARED_FOR,
    FIX_ATTESTATION,
    SAME_TASK_LATER,
    SHARED_RESOURCE,
    cause_cleared_basis,
)
from core.models.enums import (
    ConfidenceLevel,
    EvidenceCategory,
    RemediationClass,
    RerunSafety,
    TemporalLabel,
)
from core.models.evidence import EvidenceItem
from core.models.remediation import PlanCondition
from core.taxonomy.categories import FailureCategory

FC = FailureCategory

# --------------------------------------------------------------------------- cause cleared

# Evidence categories that can show the cause has changed, per failure category.
CAUSE_CLEARED_CATEGORIES: dict[FailureCategory, frozenset[EvidenceCategory]] = {
    FC.NETWORK_CONNECTIVITY: frozenset(
        {EvidenceCategory.RUN_HISTORY, EvidenceCategory.NETWORK, EvidenceCategory.INFRASTRUCTURE}
    ),
    FC.INFRASTRUCTURE: frozenset({EvidenceCategory.RUN_HISTORY, EvidenceCategory.INFRASTRUCTURE}),
    FC.RESOURCE_QUOTA: frozenset({EvidenceCategory.RUN_HISTORY, EvidenceCategory.RESOURCE}),
    FC.UPSTREAM_DEPENDENCY: frozenset({EvidenceCategory.UPSTREAM, EvidenceCategory.RUN_HISTORY}),
    FC.CONCURRENCY: frozenset({EvidenceCategory.RUN_HISTORY, EvidenceCategory.STATE}),
    FC.ORCHESTRATION_STATE: frozenset({EvidenceCategory.RUN_HISTORY, EvidenceCategory.STATE}),
    # Manual-fix categories (L10): fresh run history, e.g. the same task succeeding in a later run after the
    # engineer fixed the cause. Such a candidate must declare cause_cleared_for this category.
    FC.SOURCE_SCHEMA_DRIFT: frozenset({EvidenceCategory.RUN_HISTORY}),
    FC.CODE_LOGIC_BUG: frozenset({EvidenceCategory.RUN_HISTORY}),
    FC.CONFIGURATION: frozenset({EvidenceCategory.RUN_HISTORY}),
    FC.SECURITY_AUTHORIZATION: frozenset({EvidenceCategory.RUN_HISTORY}),
    FC.VOLUME_ANOMALY: frozenset({EvidenceCategory.RUN_HISTORY}),
}


class CauseClearedResult(BaseModel):
    accepted_ids: list[str] = Field(default_factory=list)
    rejected: dict[str, str] = Field(default_factory=dict)
    # Valid human fix attestations (CURRENT, after the failure, manual category). They let a manual-category
    # failure be considered for a rerun at all, but are never cause-cleared evidence themselves.
    attestation_ids: list[str] = Field(default_factory=list)

    @property
    def cleared(self) -> bool:
        return bool(self.accepted_ids)


def check_cause_cleared(
    category: FailureCategory,
    candidates: list[EvidenceItem],
    failure_time: datetime | None,
) -> CauseClearedResult:
    """Accept only CURRENT items collected (and, if timestamped, observed) after the failure,
    whose evidence category can demonstrate the cause changed for this failure category.

    Without a known failure time nothing can be proven to be 'after', so nothing is accepted.
    A candidate that declares ``cause_cleared_for`` speaks only to those failure categories; for
    manual-fix categories a candidate must declare it (generic run history is not enough).
    A human fix attestation (L10) is never accepted as cause-cleared evidence: it is an attestation, not
    proof. A valid one (manual category, CURRENT, recorded after the failure) is listed in
    ``attestation_ids`` so classification knows a fix was claimed; fresh evidence must still show it worked.
    """
    result = CauseClearedResult()
    allowed = CAUSE_CLEARED_CATEGORIES.get(category, frozenset())
    for item in candidates:
        eid = item.evidence_id
        scoped = item.metadata.get(CAUSE_CLEARED_FOR)
        attested = item.metadata.get(FIX_ATTESTATION) is True
        if isinstance(scoped, list) and category.value not in scoped:
            result.rejected[eid] = f"candidate speaks only to {scoped}, not {category.value}"
            continue
        if attested:
            if category not in MANUAL_CATEGORIES:
                result.rejected[eid] = f"a fix attestation cannot show a {category.value} cause cleared"
            elif failure_time is None or item.temporal_label is not TemporalLabel.CURRENT:
                result.rejected[eid] = "attestation is not CURRENT or the failure time is unknown"
            elif item.provenance.collected_at <= failure_time:
                result.rejected[eid] = "attestation recorded before the failure"
            else:
                result.attestation_ids.append(eid)
                result.rejected[eid] = "an attestation is not proof; fresh evidence must show the fix worked"
            continue
        if category in MANUAL_CATEGORIES and not isinstance(scoped, list):
            result.rejected[eid] = f"{category.value} needs a candidate that speaks to it (cause_cleared_for)"
            continue
        if failure_time is None:
            result.rejected[eid] = "failure time unknown; cannot prove evidence is after the failure"
        elif item.temporal_label is not TemporalLabel.CURRENT:
            result.rejected[eid] = f"temporal label {item.temporal_label.value} is not CURRENT"
        elif item.provenance.collected_at <= failure_time:
            result.rejected[eid] = "collected before or at the failure time"
        elif item.timestamp is not None and item.timestamp <= failure_time:
            result.rejected[eid] = "observed signal predates the failure"
        elif item.category not in allowed:
            result.rejected[eid] = (
                f"category {item.category.value} cannot show the cause cleared for {category.value}"
            )
        else:
            result.accepted_ids.append(eid)
    return result


INFERRED_CONDITION_ID = "cond-L1-inferred"
INFERRED_SOURCE_RULE = "L1.inferred_basis"


def inferred_basis_condition(cause_cleared_items: list[EvidenceItem]) -> PlanCondition | None:
    """The approver condition for INFERRED cause-cleared evidence (SPEC L1). Generated by code from the basis
    alone: the same items give the same text, in any order. None when every item is DIRECT."""
    inferred = [e for e in cause_cleared_items if cause_cleared_basis(e.metadata) != BASIS_DIRECT]
    if not inferred:
        return None
    resources = sorted({str(e.metadata[SHARED_RESOURCE]) for e in inferred
                        if isinstance(e.metadata.get(SHARED_RESOURCE), str) and e.metadata[SHARED_RESOURCE].strip()})
    sharing = (f"sharing {' and '.join(resources)}" if resources
               else "that share a resource with the failed task")
    return PlanCondition(condition_id=INFERRED_CONDITION_ID, source_rule=INFERRED_SOURCE_RULE,
                         text=f"The cause is inferred to have cleared from other tasks {sharing}; "
                              f"{_same_task_clause(inferred)}")


def _same_task_clause(inferred: list[EvidenceItem]) -> str:
    """What was checked about the failed task itself, and nothing more (no claim the reads cannot support)."""
    checks = [e.metadata[SAME_TASK_LATER] for e in sorted(inferred, key=lambda e: e.evidence_id)
              if isinstance(e.metadata.get(SAME_TASK_LATER), dict)]
    if not checks:
        return "whether the failed task itself has run successfully since was not checked."
    check = checks[0]
    task, read, limit = check.get("task_id") or "the failed task", int(check.get("read", 0)), int(check["read_limit"])
    successes = sorted(str(r) for r in check.get("later_successes") or [])
    if successes:
        shown = ", ".join(successes[:3]) + (f" and {len(successes) - 3} more" if len(successes) > 3 else "")
        return (f"{task} itself succeeded in {len(successes)} later run(s) ({shown}) among the {read} later run(s) "
                f"of it read (at most {limit} are read).")
    if read == 0:
        return f"no later run of {task} itself was found since the failure (at most {limit} later runs of it are read)."
    return (f"no later success of {task} itself was found among the {read} later run(s) of it read "
            f"(at most {limit} are read).")


# --------------------------------------------------------------------------- classification

MANUAL_CATEGORIES = frozenset(
    {
        FC.SOURCE_SCHEMA_DRIFT,
        FC.CODE_LOGIC_BUG,
        FC.CONFIGURATION,
        FC.SECURITY_AUTHORIZATION,
        FC.VOLUME_ANOMALY,
    }
)

# (category -> subcategories that are automatable; None = every subcategory, including unset)
AUTOMATABLE_SUBCATEGORIES: dict[FailureCategory, frozenset[str] | None] = {
    FC.NETWORK_CONNECTIVITY: None,
    FC.INFRASTRUCTURE: frozenset({"node_loss", "cluster_terminated"}),  # transient infra only
    FC.RESOURCE_QUOTA: frozenset({"throttling"}),
    FC.ORCHESTRATION_STATE: frozenset({"stuck_state", "scheduler_issue"}),
    FC.UPSTREAM_DEPENDENCY: None,
    FC.CONCURRENCY: None,
}


class ClassificationInput(BaseModel):
    category: FailureCategory
    subcategory: str | None = None
    root_cause_known: bool
    diagnostic_confidence: ConfidenceLevel
    rerun_safety: RerunSafety
    remediation_confidence: ConfidenceLevel
    cause_cleared_evidence_ids: list[str] = Field(default_factory=list)
    transient_recovered: bool = False
    dq_gate_worked_as_designed: bool = False
    dq_target_corrupted: bool | None = None
    dq_bad_records_quarantined: bool | None = None
    overlapping_run_active: bool | None = None
    fix_attested: bool = False
    # SPEC L9a / Part H: the failed task is a valid declared check task. Never automatable.
    declared_check_failed: bool = False


class ClassificationResult(BaseModel):
    remediation_class: RemediationClass
    rule: str
    reason: str


def _is_automatable_category(category: FailureCategory, subcategory: str | None) -> bool:
    if category not in AUTOMATABLE_SUBCATEGORIES:
        return False
    allowed = AUTOMATABLE_SUBCATEGORIES[category]
    if allowed is None:
        return True
    return subcategory in allowed


is_automatable_category = _is_automatable_category  # public name for the waiting rule (SPEC Z4.1)


def classify_remediation(inp: ClassificationInput) -> ClassificationResult:
    """Apply the L1 eligibility table. Returns the first matching row, in this priority order."""
    R = RemediationClass
    if inp.transient_recovered or inp.category is FC.TRANSIENT_RECOVERED:
        return ClassificationResult(
            remediation_class=R.NO_ACTION_REQUIRED,
            rule="L1.transient_recovered",
            reason="a later attempt succeeded; nothing is broken, never retry again",
        )

    if inp.category is FC.DATA_QUALITY:
        if (
            inp.dq_gate_worked_as_designed
            and inp.dq_target_corrupted is False
            and inp.dq_bad_records_quarantined is True
        ):
            return ClassificationResult(
                remediation_class=R.NO_ACTION_REQUIRED,
                rule="L1.dq_gate_worked",
                reason="the DQ gate appears to have worked as designed; no target corruption, bad records quarantined",
            )
        return ClassificationResult(
            remediation_class=R.MANUAL_FIX_REQUIRED,
            rule="L1.dq_violation",
            reason="data quality violation with possible target corruption or unquarantined bad data",
        )

    # A failed declared check never produces an AUTOMATABLE plan, whatever category the diagnosis reached. Only the
    # DATA_QUALITY row above may conclude NO_ACTION_REQUIRED, and only with SPEC H's evidence, never a declaration.
    if inp.declared_check_failed:
        return ClassificationResult(
            remediation_class=R.MANUAL_FIX_REQUIRED,
            rule="L9a.declared_check_failed",
            reason="a declared check task failed; a person must look at the data it checks (never re-run "
                   "automatically)",
        )

    if not inp.root_cause_known or inp.category is FC.OTHER_UNKNOWN:
        return ClassificationResult(
            remediation_class=R.MANUAL_FIX_REQUIRED,
            rule="L1.unknown_failure",
            reason="root cause unknown; no plan",
        )

    # L10 manual-fix loop: once an engineer attests the fix, a manual-category failure may be
    # re-run, but only through every remaining gate below (safety, cause cleared, confidence).
    attested_manual = inp.fix_attested and inp.category in MANUAL_CATEGORIES
    if not attested_manual and (
        inp.category in MANUAL_CATEGORIES or not _is_automatable_category(inp.category, inp.subcategory)
    ):
        return ClassificationResult(
            remediation_class=R.MANUAL_FIX_REQUIRED,
            rule="L1.manual_category",
            reason=f"{inp.category.value}/{inp.subcategory or '-'} requires a human to fix the cause",
        )

    if inp.category is FC.CONCURRENCY and inp.overlapping_run_active is True:
        return ClassificationResult(
            remediation_class=R.BLOCKED,
            rule="L1.concurrency_active",
            reason="the overlapping run is still active",
        )

    if inp.rerun_safety in (RerunSafety.UNSAFE, RerunSafety.UNKNOWN):
        return ClassificationResult(
            remediation_class=R.BLOCKED,
            rule="L1.rerun_unsafe",
            reason=f"rerun safety is {inp.rerun_safety.value}; rerun-type actions are blocked (no override)",
        )

    if not inp.cause_cleared_evidence_ids:
        return ClassificationResult(
            remediation_class=R.MANUAL_FIX_REQUIRED,
            rule="L1.cause_not_cleared",
            reason="no CURRENT evidence shows the cause has cleared",
        )

    if inp.remediation_confidence is ConfidenceLevel.LOW:
        return ClassificationResult(
            remediation_class=R.MANUAL_FIX_REQUIRED,
            rule="L1.low_remediation_confidence",
            reason="remediation confidence LOW",
        )

    return ClassificationResult(
        remediation_class=R.AUTOMATABLE,
        rule="L1.automatable",
        reason=("engineer attested the fix; " if attested_manual else "automatable category, ")
        + "cause cleared, rerun safety and remediation confidence permit a plan",
    )
