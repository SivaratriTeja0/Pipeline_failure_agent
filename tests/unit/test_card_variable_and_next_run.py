"""Manual-fix card wording, from Stage 1 on the owner's own Airflow 3.3.2 (2026-11-09).

1. A missing Airflow Variable: the card names the Variable, inert (a code span of a strictly patterned name, and only
   when the secrets scrubber and PII masker leave it unchanged); otherwise it keeps "named in the log line".
2. The next scheduled run: a paused DAG says it is paused; a time already past is never shown as upcoming.
Presentation only: neither changes a category, rerun safety, a plan or its hash.
"""

from datetime import datetime, timedelta, timezone

import pytest

from core.remediation.guidance import NAMED_IN_THE_LOG, SIGNAL_GUIDANCE, SignalLine, fill
from core.evidence.normalizer import NormalizedSignal as NS
from core.remediation.solution_card import PAUSED_NOTE, TEST_RUN_STEP, variable_named
from core.remediation.solution_card import test_run_step as run_step  # not a test

NOW = datetime(2026, 11, 9, 12, 0, tzinfo=timezone.utc)
AIRFLOW3 = "AirflowRuntimeError: VARIABLE_NOT_FOUND: {'message': 'Variable retail_dashboard_job_id not found'}"


def line(text: str, signal: str = "MISSING_VARIABLE") -> SignalLine:
    return SignalLine(signal=signal, line=text, evidence_id="ev-1")


@pytest.mark.parametrize("text, shown", [
    (AIRFLOW3, "`retail_dashboard_job_id`"),
    ("KeyError: 'Variable sales_threshold does not exist'", "`sales_threshold`"),
    ("Variable `orders.batch-size` not found", "`orders.batch-size`"),
])
def test_the_card_names_the_missing_variable_inert(text, shown):
    assert variable_named(line(text)) == shown
    step = fill(SIGNAL_GUIDANCE[NS.MISSING_VARIABLE].steps[0], task="t", run="r", dag="d", variable=shown)
    assert step == f"In Airflow, open Admin > Variables and look for the Variable {shown}."


@pytest.mark.parametrize("text", [
    "Variable <script>alert(1)</script> not found",       # markup is not a Variable name
    "Variable a*b not found", "Variable [x](http://e.vil) not found", "Variable `a`b` not found",
    "Variable AKIAIOSFODNN7EXAMPLE not found",            # looks like a secret: the scrubber changes it
    "Variable " + "x" * 251 + " not found",               # longer than the pattern allows
    "the run ended",                                      # no name at all
])
def test_anything_but_a_plain_name_keeps_the_generic_words(text):
    assert variable_named(line(text)) == NAMED_IN_THE_LOG


def test_only_a_missing_variable_signal_names_one():
    assert variable_named(line(AIRFLOW3, signal="TIMEOUT")) == NAMED_IN_THE_LOG
    assert variable_named(None) == NAMED_IN_THE_LOG
    assert fill("look for the Variable {variable}.", task="t", run="r", dag="d") == \
        "look for the Variable named in the log line."


def test_a_paused_dag_says_it_is_paused():
    assert run_step(NOW + timedelta(hours=1), now=NOW, paused=True) == f"{TEST_RUN_STEP} {PAUSED_NOTE}"
    assert run_step(None, now=NOW, paused=True) == f"{TEST_RUN_STEP} {PAUSED_NOTE}"


def test_a_past_next_run_is_never_shown_as_upcoming():
    past = run_step(datetime(2026, 11, 9, 3, 0, tzinfo=timezone.utc), now=NOW)
    assert "Or wait until" not in past
    assert past.endswith("was due at 2026-11-09 03:00 UTC and has not started: check that the Airflow scheduler is "
                         "running.")


def test_a_future_next_run_and_no_next_run_are_unchanged():
    assert run_step(datetime(2026, 11, 10, 3, 0, tzinfo=timezone.utc), now=NOW) == \
        f"{TEST_RUN_STEP} Or wait until the next scheduled run at 2026-11-10 03:00 UTC, then click Re-check."
    assert run_step(None, now=NOW) == TEST_RUN_STEP
