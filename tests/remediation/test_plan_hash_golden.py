"""Golden plan hashes (permanent). Three fixed plans against FAKE AIRFLOW (DEMO): a single-task plan, a whole-run plan
and a plan carrying an F1 condition. Their hashes were computed from the code before SPEC L9a existed (commit 1eb8d8c)
and must never change unless a SPEC change to the hashed fields or the selector is approved: any drift means a plan an
approver saw could hash differently from the one executed.
"""

from core.models.remediation import compute_plan_hash
from tests.healing_helpers import build, trigger

SINGLE_TASK = "b0b3a66e3d2ac2432787d844b5d0a02e78de67f171032ebb3b313980d120fa09"
WHOLE_RUN = "099ddd1e098bcc0f5a3fda0f537e342a9ca1a2edc61d282cd0133fbbc0012014"
WITH_F1_CONDITION = "9be2c29560b2081130934710468a209adee29f9d200e898ce55285e7735b2f11"


def _no_marker(state) -> None:
    for log in state.logs:
        log["content"] = "\n".join(ln for ln in log["content"].splitlines() if "[triage]" not in ln) + "\n"


def test_golden_single_task_plan():
    plan = build().plan
    assert (plan.action_type.value, plan.recovery_scope.value) == ("RETRY_FAILED_TASK", "FAILED_TASK")
    assert sorted(t.task_id for t in plan.task_instances_to_clear) == ["load", "publish"]
    assert compute_plan_hash(plan) == SINGLE_TASK


def test_golden_whole_run_plan():
    plan = build("multi_failure").plan
    assert (plan.action_type.value, plan.recovery_scope.value) == ("RETRY_FAILED_DAG_RUN", "FAILED_DAG_RUN")
    assert sorted(t.task_id for t in plan.task_instances_to_clear) == [
        "extract_customers", "extract_orders", "merge", "publish"]
    assert compute_plan_hash(plan) == WHOLE_RUN


def test_golden_plan_with_an_f1_condition():
    h = build(run_triage=False, mutate=_no_marker)
    h.orch.declare_idempotency("sales_etl", "load", h.registration, h.who("alice"), same_final_state=True,
                               no_external_side_effects=True)
    h.triage = trigger(h, "hero_transient_network")
    plan = h.plan
    assert "F1.declaration" in {c.source_rule for c in plan.conditions}
    assert compute_plan_hash(plan) == WITH_F1_CONDITION
