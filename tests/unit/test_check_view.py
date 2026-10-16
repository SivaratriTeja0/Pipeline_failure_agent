"""SPEC L9a in the UI: the verification panel lists the covered tasks and the check task, and always says a passing
check does not prove data correctness."""

from frontend.check_view import CHECK_CAVEAT_TEXT, check_caveat_line, declared_check_rows

RESULT = {"declared_checks": [
    {"check_task": "validate_load", "covered_task_ids": ["load"], "outcome": "PASSED",
     "reason": "succeeded after the dispatch", "declared_by": "alice", "declared_on": "2026-10-09",
     "declaration_id": "chk-0123456789abcdef", "policy_digest": "d" * 64},
    {"check_task": "validate_counts", "covered_task_ids": ["load", "publish"], "outcome": "ABSENT",
     "reason": "declaration does not count: revoked by alice on 2026-10-10"}]}


def test_the_panel_lists_each_check_task_with_its_covered_tasks_and_result():
    rows = declared_check_rows(RESULT)
    assert [(r["check task"], r["covers"], r["result"]) for r in rows] == [
        ("validate_load", "load", "passed after the fix"),
        ("validate_counts", "load, publish", "declaration does not count")]
    assert rows[0]["declared by"] == "alice on 2026-10-09" and rows[0]["declaration"] == "chk-0123456789abcdef"
    assert "revoked" in rows[1]["why"]


def test_the_caveat_is_always_the_exact_sentence():
    assert CHECK_CAVEAT_TEXT == "A passing check does not prove data correctness"
    assert check_caveat_line().startswith(CHECK_CAVEAT_TEXT)


def test_no_declared_checks_means_no_table():
    assert declared_check_rows({}) == [] and declared_check_rows({"declared_checks": []}) == []
