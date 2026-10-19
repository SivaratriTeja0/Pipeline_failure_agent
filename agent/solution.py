"""LLM writer for the Solution card's prose (Phase 7, X3).

The model receives the already-validated diagnosis and plan as trusted context, and the sanitized
evidence as untrusted delimited blocks. It returns ``SolutionDraft`` (prose only); anything else fails
strict validation and the card falls back to deterministic text. The card itself is assembled by
``core.remediation.solution_card``, which renders every statement about the agent's own actions from the plan.
"""

from pydantic import BaseModel

from agent.evidence_pipeline import EvidencePipeline, model_evidence
from agent.llm_provider import LLMProvider, LLMRequest, LLMUnavailableError
from agent.prompts import SOLUTION_SYSTEM, render_context
from agent.schemas import LLMOutputError, parse_llm_json
from core.evidence.conventions import FIX_ATTESTATION
from core.models.guided import SolutionDraft
from core.models.remediation import RemediationPlan
from core.models.report import UniversalTriageReport
from core.remediation.solution_card import fix_type_for


class DraftResult(BaseModel):
    draft: SolutionDraft | None
    rejected_reason: str | None = None


def write_solution(provider: LLMProvider, report: UniversalTriageReport, plan: RemediationPlan | None, *,
                   send_code_excerpt: bool = False) -> DraftResult:
    visible = model_evidence(report.evidence, send_code_excerpt=send_code_excerpt)  # SPEC Part H
    context = {
        "fix_type": fix_type_for(report).value,
        "pipeline_id": report.pipeline_id, "task_id": report.task_id, "execution_id": report.execution_id,
        "failure_category": report.failure_category.value, "failure_subcategory": report.failure_subcategory,
        "root_cause": report.root_cause.model_dump(mode="json"),
        "primary_failure": report.primary_failure.model_dump(mode="json"),
        "remediation_class": report.remediation_class.value, "rerun_safety": report.rerun_safety.value,
        "plan": None if plan is None else {
            "action_type": plan.action_type.value if plan.action_type else None,
            "task_instances_to_clear": [t.task_id for t in plan.task_instances_to_clear]},
        "evidence_ids": [e.evidence_id for e in visible],
        # a person fixed the cause and fresh evidence confirmed it; the plan re-runs the original failed run
        "fix_attested": any(e.metadata.get(FIX_ATTESTATION) is True for e in report.evidence),
    }
    request = LLMRequest(role="solution", system=SOLUTION_SYSTEM,
                         messages=[{"role": "user", "content": render_context(context, EvidencePipeline.wrap(visible))}],
                         context=context)
    try:
        response = provider.generate(request)
        draft = parse_llm_json(response.text, SolutionDraft)
    except (LLMUnavailableError, LLMOutputError) as exc:
        return DraftResult(draft=None, rejected_reason=f"solution prose rejected: {exc}")
    known = set(context["evidence_ids"])
    cited = set(draft.plain_cause.evidence_ids) | {i for s in draft.steps for i in s.evidence_ids}
    unknown = sorted(cited - known)
    if unknown:
        return DraftResult(draft=None, rejected_reason=f"solution prose cited unknown evidence {unknown}")
    return DraftResult(draft=draft)
