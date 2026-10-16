"""I23 (SPEC L9a): declared check tasks at verification, LIVE against FAKE AIRFLOW (DEMO), plus the pure judgement.

VERIFIED needs every applicable check to pass; a failed one is RECOVERY_FAILED; anything PENDING (skipped, not run
again, not in the plan, unreadable) is INCONCLUSIVE; ABSENT declarations are listed with their reasons; every verdict
records the declaration id and digest it used. Only Airflow's own try numbers and timestamps decide "ran again".
"""

from datetime import timedelta

from actions.verification.data_checks import CHECK_CAVEAT, CheckOutcome, judge_checks
from core.models.enums import VerificationDepth, VerificationStatus
from core.remediation.selector import RunSnapshot, TaskInstanceSnapshot
from core.safety.check_declaration import check_check_declaration
from demo.scenarios.run_triage import DEMO_NOW
from tests.check_task_helpers import (
    CHECK,
    CHECK_POLICY,
    DAYS,
    GRAPH,
    STATEMENTS,
    add_check,
    check_harness,
    declaration,
    verified,
)
from tests.healing_helpers import HERO_RUN

T0 = DEMO_NOW  # Airflow's own times below; the agent's clock is never compared with them


def test_I23_a_passing_check_after_the_dispatch_gives_state_and_data_checks_with_the_exact_wording():
    h = check_harness()
    assert CHECK in {t.task_id for t in h.plan.task_instances_to_clear}  # upstream_failed: in the cascade
    status, depth, result = verified(h)
    assert status is VerificationStatus.VERIFIED and depth is VerificationDepth.STATE_AND_DATA_CHECKS
    assert f"a declared check task succeeded: {CHECK} (declared by alice on " in result["detail"]
    assert "correct" not in result["detail"]
    [shown] = result["declared_checks"]
    used = h.store.get_check_declaration("sales_etl", CHECK)
    assert shown["check_task"] == CHECK and shown["covered_task_ids"] == ["load"] and shown["outcome"] == "PASSED"
    assert shown["declaration_id"] == used.declaration_id and shown["policy_digest"] == used.policy_digest
    assert result["check_caveat"] == CHECK_CAVEAT == "a passing check does not prove data correctness"


def test_I23_a_failed_check_after_the_dispatch_gives_recovery_failed_even_when_the_covered_task_succeeded():
    h = check_harness(after="failed")
    status, _, result = verified(h)
    assert status is VerificationStatus.RECOVERY_FAILED
    assert f"a declared check task failed: {CHECK}" in result["detail"]
    assert h.state.ti("sales_etl", HERO_RUN, "load", -1)["state"] == "success"


def test_I23_stale_success_an_old_check_success_is_ignored_and_the_result_is_inconclusive():
    """The check ran (all_done) and succeeded before the dispatch; the covered task is cleared and rerun; the check
    is not in the enumerated list and does not run again. Its old success never counts."""
    h = check_harness(before="success", trigger_rule="all_done")
    assert CHECK not in {t.task_id for t in h.plan.task_instances_to_clear}
    status, depth, result = verified(h)
    assert status is VerificationStatus.INCONCLUSIVE and depth is VerificationDepth.STATE_ONLY
    [shown] = result["declared_checks"]
    assert shown["outcome"] == "PENDING" and "not in the plan" in shown["reason"]


def test_I23_a_skipped_check_gives_inconclusive_never_success():
    h = check_harness(after="skipped")
    status, depth, result = verified(h)
    assert status is VerificationStatus.INCONCLUSIVE and depth is VerificationDepth.STATE_ONLY
    assert "skipped" in result["declared_checks"][0]["reason"]


def test_I23_a_clear_set_with_no_covered_task_does_not_require_the_check():
    h = check_harness(before="success", covers="extract")  # covers extract, which is never cleared
    status, depth, result = verified(h)
    assert status is VerificationStatus.VERIFIED and depth is VerificationDepth.STATE_ONLY
    assert result["declared_checks"][0]["outcome"] == "NOT_REQUIRED"


def test_I23_no_valid_declaration_gives_state_only_and_an_absent_one_is_listed_with_its_reason():
    plain = check_harness(declare=False)
    status, depth, result = verified(plain)
    assert status is VerificationStatus.VERIFIED and depth is VerificationDepth.STATE_ONLY
    assert "declared_checks" not in result or result["declared_checks"] == []
    h = check_harness()
    h.orch.revoke_check_task("sales_etl", CHECK, h.who("alice"), "check retired")
    status, depth, result = verified(h)
    assert status is VerificationStatus.VERIFIED and depth is VerificationDepth.STATE_ONLY
    [shown] = result["declared_checks"]
    assert shown["outcome"] == "ABSENT" and "revoked" in shown["reason"] and shown["declaration_id"]


def test_I23_verified_needs_every_applicable_check_to_pass():
    """Two checks cover load: one passes, the other is skipped. One PENDING is enough for INCONCLUSIVE."""
    second = SECOND
    h = check_harness(extra_checks=(second,))
    h.state.clear_task_outcomes = {second: "skipped"}
    status, depth, result = verified(h)
    outcomes = {c["check_task"]: c["outcome"] for c in result["declared_checks"]}
    assert outcomes == {CHECK: "PASSED", second: "PENDING"}
    assert status is VerificationStatus.INCONCLUSIVE and depth is VerificationDepth.STATE_ONLY


SECOND = "validate_load_counts"


def test_I23_mirror_one_pass_and_one_fail_gives_recovery_failed():
    h = check_harness(extra_checks=(SECOND,))
    h.state.clear_task_outcomes = {SECOND: "failed"}
    status, _, result = verified(h)
    assert status is VerificationStatus.RECOVERY_FAILED
    assert f"a declared check task failed: {SECOND}" in result["detail"]


def test_I23_mirror_one_pass_and_one_absent_verifies_and_shows_the_absent_reason():
    h = check_harness(extra_checks=(SECOND,))
    h.orch.revoke_check_task("sales_etl", SECOND, h.who("alice"), "replaced by validate_load")
    status, depth, result = verified(h)
    outcomes = {c["check_task"]: (c["outcome"], c["reason"]) for c in result["declared_checks"]}
    assert status is VerificationStatus.VERIFIED and depth is VerificationDepth.STATE_AND_DATA_CHECKS
    assert outcomes[CHECK][0] == "PASSED" and outcomes[SECOND][0] == "ABSENT" and "revoked" in outcomes[SECOND][1]


def test_I23_mirror_failed_wins_over_pending():
    h = check_harness(extra_checks=(SECOND,))
    h.state.clear_task_outcomes = {CHECK: "skipped", SECOND: "failed"}
    status, _, result = verified(h)
    outcomes = {c["check_task"]: c["outcome"] for c in result["declared_checks"]}
    assert outcomes == {CHECK: "PENDING", SECOND: "FAILED"} and status is VerificationStatus.RECOVERY_FAILED


def test_I23_unreadable_declarations_never_verify():
    h = check_harness()
    h.orch._executor._verifier._check_declarations = lambda pipeline_id: (_ for _ in ()).throw(OSError("db down"))
    status, _, result = verified(h)
    assert status is VerificationStatus.INCONCLUSIVE and "declared checks could not be read" in result["detail"]


# ----------------------------------------------------------------------------- the pure judgement


def snapshot(*, load_try=2, load_end=T0 + timedelta(minutes=10), check_state="success", check_try=1,
             check_start=None):
    return RunSnapshot(dag_id="sales_etl", dag_run_id=HERO_RUN, run_state="success", task_instances=[
        TaskInstanceSnapshot(task_id="load", try_number=load_try, state="success", upstream_task_ids=["extract"],
                             start_date=T0 + timedelta(minutes=9), end_date=load_end),
        TaskInstanceSnapshot(task_id=CHECK, try_number=check_try, state=check_state, upstream_task_ids=["load"],
                             start_date=check_start)])


def judge(snap, *, enumerated=None):
    valid = check_check_declaration(declaration(), CHECK_POLICY, GRAPH, now=DEMO_NOW, ttl_days=DAYS)
    [verdict] = judge_checks([valid], cleared={"load"}, enumerated_tries=enumerated or {"load": 1}, snapshot=snap)
    return verdict


def test_I23_a_check_not_in_the_enumerated_list_and_not_rerun_gives_pending():
    verdict = judge(snapshot(check_start=T0 - timedelta(minutes=5)))  # ran before the covered task's rerun
    assert verdict.outcome is CheckOutcome.PENDING and "not in the plan" in verdict.reason


def test_I23_a_check_outside_the_plan_counts_only_after_the_covered_rerun_ended_by_airflows_own_clock():
    """Skewed clocks: the agent's clock plays no part. Airflow says the check started 30 s after load's rerun ended,
    so it counts, whatever time the agent's clock shows; one second before that end, it does not."""
    after = judge(snapshot(check_start=T0 + timedelta(minutes=10, seconds=30)))
    assert after.outcome is CheckOutcome.PASSED
    before = judge(snapshot(check_start=T0 + timedelta(minutes=9, seconds=59)))
    assert before.outcome is CheckOutcome.PENDING


def test_I23_a_check_outside_the_plan_is_pending_while_the_covered_rerun_has_not_ended():
    running = snapshot(load_end=None, check_start=T0 + timedelta(minutes=11))
    assert judge(running).outcome is CheckOutcome.PENDING
    not_rerun = snapshot(load_try=1, check_start=T0 + timedelta(minutes=11))  # load's try never rose
    assert judge(not_rerun).outcome is CheckOutcome.PENDING


def test_I23_a_check_starting_exactly_when_the_covered_rerun_ended_does_not_count():
    """Equal Airflow timestamps cannot show the check read the rerun's data: strictly after only."""
    assert judge(snapshot(check_start=T0 + timedelta(minutes=10))).outcome is CheckOutcome.PENDING


def test_I23_a_check_with_no_start_time_does_not_count():
    assert judge(snapshot(check_start=None)).outcome is CheckOutcome.PENDING


def test_I23_overlapping_retries_the_check_must_start_after_the_covered_tasks_last_try_ended():
    """load was retried (try 3 ended at T0+20m); a check that started after try 2 ended (T0+10m) but while try 3 was
    still running read data that was still changing: it does not count."""
    snap = snapshot(load_try=3, load_end=T0 + timedelta(minutes=20), check_start=T0 + timedelta(minutes=15))
    assert judge(snap).outcome is CheckOutcome.PENDING
    later = snapshot(load_try=3, load_end=T0 + timedelta(minutes=20), check_start=T0 + timedelta(minutes=21))
    assert judge(later).outcome is CheckOutcome.PASSED


def test_I23_an_enumerated_check_counts_only_on_a_higher_try_number():
    same_try = judge(snapshot(check_try=0), enumerated={"load": 1, CHECK: 0})
    assert same_try.outcome is CheckOutcome.PENDING
    assert judge(snapshot(check_try=1), enumerated={"load": 1, CHECK: 0}).outcome is CheckOutcome.PASSED
