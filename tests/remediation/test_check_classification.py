"""I23 (SPEC L9a, Part H): a failed declared check task at diagnosis, the classification guard, and the plan hash.

A failed declared check is steered to DATA_QUALITY only when no network, infrastructure, resource or authorization
signal is present; it is never AUTOMATABLE, and never NO_ACTION_REQUIRED on the declaration alone.
"""

import pytest

from agent.triage_agent import steer_declared_check_to_data_quality
from core.models.enums import ConfidenceLevel, RemediationClass, RerunSafety
from core.models.remediation import compute_plan_hash
from core.remediation.classification import ClassificationInput, classify_remediation
from core.taxonomy.categories import FailureCategory
from core.taxonomy.preclassifier import preclassify
from tests.check_task_helpers import CHECK, STATEMENTS, add_check, check_harness, register_check
from tests.healing_helpers import HERO_RUN, build, trigger

RESET = "psycopg2.OperationalError: server closed the connection unexpectedly: Connection reset by peer"
MISSING_COLUMN = "AnalysisException: cannot resolve column 'amount' given input columns [id, customer_id]"


def failed_check_run(*lines: str):
    """The failed run: load and publish succeeded; the declared check's log has ``lines``, the last one its final
    error."""
    def mutate(state) -> None:
        add_check(before="failed")(state)
        for ti in state.task_instances:
            if ti["dag_run_id"] == HERO_RUN and ti["task_id"] in ("load", "publish"):
                ti.update(state="success", try_number=1)
        template = next(e for e in state.logs if e["dag_run_id"] == HERO_RUN and e["task_id"] == "load")
        content = "".join(f"[2026-10-09T00:04:2{i}+00:00] {{taskinstance.py:2905}} ERROR - {line}\n"
                          for i, line in enumerate(lines))
        state.logs.append({**template, "task_id": CHECK, "try_number": 1, "content": content})
    return mutate


def diagnose_failed_check(*lines: str, declared: bool, exception: str | None = "final"):
    h = build(run_triage=False, mutate=failed_check_run(*lines))
    register_check(h)
    if declared:
        h.orch.declare_check_task("sales_etl", CHECK, h.registration, h.who("alice"), covered_task_ids=["load"],
                                  **STATEMENTS)
    reported = lines[-1] if exception == "final" else (exception or "")
    h.triage = trigger(h, "hero_transient_network", {"task_id": CHECK, "try_number": 1, "exception": reported})
    return h.triage


def test_I23_a_failed_declared_check_with_no_network_signal_is_steered_to_data_quality_and_never_has_a_plan():
    result = diagnose_failed_check(MISSING_COLUMN, declared=True)
    report = result.report
    assert report.failure_category is FailureCategory.DATA_QUALITY
    assert report.remediation_class is RemediationClass.MANUAL_FIX_REQUIRED and result.plan is None
    assert any(line.startswith(f"a declared check task failed: {CHECK}, covering load") for line in report.limitations)


def test_I23_a_declared_check_failing_with_a_connection_reset_keeps_its_normal_classification():
    """Steer only (user decision 2026-10-16): the category stays network, as without the declaration; the SPEC line
    still holds, so it is never automatable."""
    with_decl = diagnose_failed_check(RESET, declared=True).report
    without = diagnose_failed_check(RESET, declared=False).report
    assert with_decl.failure_category is without.failure_category is FailureCategory.NETWORK_CONNECTIVITY
    assert with_decl.remediation_class is RemediationClass.MANUAL_FIX_REQUIRED
    assert any(line.startswith(f"a declared check task failed: {CHECK}") for line in with_decl.limitations)


RETRY_RESET = "Connection reset by peer while reading the batch; retrying in 5s (attempt 1 of 3)"


@pytest.mark.parametrize("exception", ["final", None])
def test_I23_a_harmless_reset_retry_line_does_not_stop_the_steer_when_the_final_error_is_a_missing_column(exception):
    """The check task's log shows a retried connection reset, but its final failure is a missing column: the final
    error decides. With the reported exception, and without it (the last signal line of the log)."""
    report = diagnose_failed_check(RETRY_RESET, MISSING_COLUMN, declared=True, exception=exception).report
    assert report.failure_category is FailureCategory.DATA_QUALITY
    assert report.remediation_class is RemediationClass.MANUAL_FIX_REQUIRED


def test_I23_a_final_connection_reset_after_a_data_error_is_not_steered():
    report = diagnose_failed_check(MISSING_COLUMN, RESET, declared=True, exception=None).report
    assert report.failure_category is not FailureCategory.DATA_QUALITY
    assert report.remediation_class is RemediationClass.MANUAL_FIX_REQUIRED


@pytest.mark.parametrize("line, steer", [
    (RESET, False),                                                    # network
    ("airflow.exceptions.AirflowException: Task received SIGKILL", False),  # infrastructure / resource
    ("java.lang.OutOfMemoryError: Java heap space", False),             # resource
    ("403 Forbidden: permission denied for table orders", False),       # authorization
    (MISSING_COLUMN, True),
    ("DQ gate failed: expectation failed for 12 rows", True),
])
def test_I23_steering_is_decided_from_the_signals(line, steer):
    assert steer_declared_check_to_data_quality(preclassify(line)) is steer


@pytest.mark.parametrize("category", [FailureCategory.NETWORK_CONNECTIVITY, FailureCategory.UPSTREAM_DEPENDENCY,
                                      FailureCategory.INFRASTRUCTURE, FailureCategory.DATA_QUALITY])
def test_I23_a_failed_declared_check_is_never_automatable_whatever_the_category(category):
    base = dict(category=category, root_cause_known=True, diagnostic_confidence=ConfidenceLevel.HIGH,
                rerun_safety=RerunSafety.SAFE, remediation_confidence=ConfidenceLevel.HIGH,
                cause_cleared_evidence_ids=["ev-1"])
    assert classify_remediation(ClassificationInput(**base)).remediation_class in (
        RemediationClass.AUTOMATABLE, RemediationClass.MANUAL_FIX_REQUIRED)  # the control: what it would be without
    got = classify_remediation(ClassificationInput(**base, declared_check_failed=True))
    assert got.remediation_class is RemediationClass.MANUAL_FIX_REQUIRED


def test_I23_a_failed_declared_check_alone_never_gives_no_action_but_spec_h_evidence_still_can():
    base = dict(category=FailureCategory.DATA_QUALITY, root_cause_known=True,
                diagnostic_confidence=ConfidenceLevel.HIGH, rerun_safety=RerunSafety.SAFE,
                remediation_confidence=ConfidenceLevel.HIGH, declared_check_failed=True)
    assert classify_remediation(ClassificationInput(**base)).remediation_class is RemediationClass.MANUAL_FIX_REQUIRED
    with_evidence = classify_remediation(ClassificationInput(
        **base, dq_gate_worked_as_designed=True, dq_target_corrupted=False, dq_bad_records_quarantined=True))
    assert with_evidence.remediation_class is RemediationClass.NO_ACTION_REQUIRED


# ----------------------------------------------------------------------------- the plan hash is untouched



def test_I23_a_declaration_does_not_change_the_selector_or_the_plan_hash():
    """A check task that already ran (all_done) is not in the plan; declaring it changes neither the enumerated list
    nor the hash."""
    without = check_harness(before="success", trigger_rule="all_done", declare=False).plan
    with_decl = check_harness(before="success", trigger_rule="all_done", declare=True).plan
    assert [t.model_dump() for t in with_decl.task_instances_to_clear] == \
        [t.model_dump() for t in without.task_instances_to_clear]
    assert CHECK not in {t.task_id for t in with_decl.task_instances_to_clear}
    assert compute_plan_hash(with_decl) == compute_plan_hash(without)
