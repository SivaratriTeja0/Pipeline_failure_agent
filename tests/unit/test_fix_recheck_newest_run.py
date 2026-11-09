"""The re-check after "I applied the fix" judges by the newest later run (SPEC L10), from Stage 1 on the owner's own
Airflow 3.3.2 (2026-11-09).

refresh_dashboard failed on 09-23 (a missing Variable), failed again with the same error on 09-24 (04:16), then
succeeded on 09-24 (04:36), 09-25, 09-26 and 09-28. The re-check on 11-09 said REFUTED ("the fix does not seem to have
worked") because one later run had repeated the error, although four newer runs succeeded after it. It also said "No
run of refresh_dashboard has succeeded since the failure". Both were wrong.

What does not change: the later successes are older than the freshness limit (STALE), so they still cannot confirm
the fix; nothing becomes executable; REFUTED stays when the newest later run failed with the same error.
"""

from datetime import datetime, timezone

from core.evidence.conventions import (
    BASIS_DIRECT,
    CAUSE_CLEARED_BASIS,
    CAUSE_CLEARED_CANDIDATE,
    CAUSE_CLEARED_FOR,
    LATER_TASK_RUNS,
    MANUAL_FIX_CATEGORIES,
)
from core.models.evidence import EvidenceItem, Provenance
from core.models.enums import EvidenceCategory, Reliability, TemporalLabel
from core.remediation.fix_confirmation import FixVerdict, assess_fix
from core.taxonomy.categories import FailureCategory

FAILED_AT = datetime(2026, 9, 23, 11, 33, tzinfo=timezone.utc)
NOW = datetime(2026, 11, 9, 10, 30, tzinfo=timezone.utc)
SIGNAL = {"MISSING_VARIABLE"}


def later_runs(*, successes: int, failures: list[dict], newest_failed: bool, newest: datetime,
               label: TemporalLabel = TemporalLabel.STALE) -> EvidenceItem:
    """The later-runs item as the Airflow adapter builds it; the candidate flag is False when the newest later
    run failed (adapters/airflow/adapter.py, failures_after)."""
    confirming = ({"dag_run_id": "scheduled__2026-09-28T03:00:00+00:00", "run_type": "scheduled",
                   "date_source": "logical_date", "date": "2026-09-28T03:00:00+00:00",
                   "failed_date": "2026-09-23T11:21:46+00:00"} if successes else None)
    return EvidenceItem(
        evidence_id="ev-later", category=EvidenceCategory.RUN_HISTORY, source="airflow:task_runs_since",
        platform="airflow", timestamp=newest, execution_id="manual__2026-09-23T11:21:50.488847+00:00",
        description="later runs", reliability=Reliability.MEDIUM, temporal_label=label,
        provenance=Provenance(adapter="airflow", capability="run_history", tool="get_run_history",
                              source="airflow:task_runs_since", collected_at=NOW, investigation_cycle=1),
        metadata={CAUSE_CLEARED_CANDIDATE: bool(successes) and not newest_failed, CAUSE_CLEARED_BASIS: BASIS_DIRECT,
                  CAUSE_CLEARED_FOR: sorted(MANUAL_FIX_CATEGORIES),
                  LATER_TASK_RUNS: {"successes": successes, "failures": failures, "confirming_run": confirming,
                                    "not_counted": []}})


def check(item: EvidenceItem):
    return assess_fix(category=FailureCategory.CONFIGURATION, task_id="refresh_dashboard", original_signals=SIGNAL,
                      fresh=[item], failure_time=FAILED_AT, run_still_failed=True)


REPEAT_0924 = {"dag_run_id": "scheduled__2026-09-24T03:00:00+00:00", "try_number": 2,
               "end_date": "2026-09-24T04:16:20+00:00", "signals": ["MISSING_VARIABLE"]}


def test_an_older_repeat_followed_by_newer_successes_is_not_refuted():
    result = check(later_runs(successes=4, failures=[REPEAT_0924], newest_failed=False,
                              newest=datetime(2026, 9, 28, 4, 18, tzinfo=timezone.utc)))
    assert result.verdict is FixVerdict.UNCONFIRMED  # still not confirmed: the successes are STALE
    text = " ".join([result.summary, *result.still_unknown])
    assert "does not seem to have worked" not in text
    assert "No run of refresh_dashboard has succeeded since the failure" not in text  # four did
    assert "too old" in text and "2026-09-28" in text and "a fresh run of refresh_dashboard" in text.lower()


def test_the_newest_later_run_failing_with_the_same_error_is_still_refuted():
    newest_fail = {**REPEAT_0924, "dag_run_id": "scheduled__2026-09-29T03:00:00+00:00",
                   "end_date": "2026-09-29T04:10:00+00:00"}
    result = check(later_runs(successes=4, failures=[newest_fail], newest_failed=True,
                              newest=datetime(2026, 9, 29, 4, 10, tzinfo=timezone.utc)))
    assert result.verdict is FixVerdict.REFUTED
    assert "scheduled__2026-09-29T03:00:00+00:00" in result.summary


def test_a_repeat_with_no_later_success_is_still_refuted():
    result = check(later_runs(successes=0, failures=[REPEAT_0924], newest_failed=True,
                              newest=datetime(2026, 9, 24, 4, 16, tzinfo=timezone.utc)))
    assert result.verdict is FixVerdict.REFUTED


def test_a_fresh_newest_success_after_an_older_repeat_confirms():
    result = check(later_runs(successes=1, failures=[REPEAT_0924], newest_failed=False,
                              newest=datetime(2026, 11, 9, 9, 0, tzinfo=timezone.utc), label=TemporalLabel.CURRENT))
    assert result.verdict is FixVerdict.CONFIRMED
