"""Code-generated plan conditions (SPEC C9, L1, L10): the single source used when a plan is built and when an
existing, unexecuted plan is checked before approval or execution.

Rerun-safety conditions (source_rule R<n>) come from the rerun-safety engine and are left as they are; the
conditions listed here are derived only from the plan's cause-cleared evidence, so the same evidence always
yields the same conditions.
"""

from core.evidence.conventions import LATER_TASK_RUNS
from core.models.evidence import EvidenceItem
from core.models.remediation import PlanCondition, RemediationPlan
from core.remediation.classification import INFERRED_SOURCE_RULE, inferred_basis_condition
from core.remediation.fix_confirmation import FIX_CONFIRMED_SOURCE_RULE, fix_confirmation_condition

CODE_CONDITION_RULES = frozenset({INFERRED_SOURCE_RULE, FIX_CONFIRMED_SOURCE_RULE})


def code_conditions(cause_cleared_items: list[EvidenceItem]) -> list[PlanCondition]:
    """The L1 inferred-basis and L10 fix-confirmation conditions these cause-cleared items require."""
    items = sorted(cause_cleared_items, key=lambda e: e.evidence_id)
    out: list[PlanCondition] = []
    inferred = inferred_basis_condition(items)
    if inferred is not None:
        out.append(inferred)
    confirming = next((info["confirming_run"] for info in (e.metadata.get(LATER_TASK_RUNS) for e in items)
                       if isinstance(info, dict) and isinstance(info.get("confirming_run"), dict)), None)
    if confirming is not None:
        out.append(fix_confirmation_condition(confirming))
    return out


def current_conditions(plan: RemediationPlan, cause_cleared_items: list[EvidenceItem]) -> list[PlanCondition] | None:
    """The plan's conditions as they must be today (its rerun-safety conditions plus the code-generated ones), or
    None if the plan already carries exactly those."""
    kept = [c for c in plan.conditions if c.source_rule not in CODE_CONDITION_RULES]
    expected = kept + code_conditions(cause_cleared_items)

    def key(conditions: list[PlanCondition]) -> list[tuple[str, str, str, str | None]]:
        return sorted((c.condition_id, c.text, c.source_rule, c.machine_check) for c in conditions)

    return None if key(expected) == key(plan.conditions) else expected
