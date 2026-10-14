"""Rerun-safety marker for Airflow task code (copy this file into your DAG repository).

Airflow cannot tell whether a failed task wrote to its target, so the triage agent blocks re-running it ("rerun
safety is not proven", rule R8). One line in the task's own log fixes that. Call these where they are true:

    from triage_marker import before_first_write, writing

    def load(**context):
        before_first_write()          # nothing has been written yet
        rows = extract()              # a failure here is a safe, pre-write failure
        with writing():               # logs "mid_write" now, and "committed" only if the block succeeds
            write(rows)

Or call ``write_started()`` and ``write_committed()`` yourself. Rules the agent applies:
- it reads the markers only from the failed attempt's own task log;
- every marker counts and the most conservative wins, so a later "committed" overrides an earlier "pre_write";
- a marker never makes a rerun safe by itself: the task's registered policy must also say it is idempotent.

Standard library only, so it works in any Airflow image. It writes to the "airflow.task" logger, which Airflow
puts in the task log.
"""

import logging
from collections.abc import Iterator
from contextlib import contextmanager

LOGGER_NAME = "airflow.task"
_log = logging.getLogger(LOGGER_NAME)


def _marker(target_write: str, failure_stage: str) -> None:
    _log.info("[triage] target_write=%s failure_stage=%s", target_write, failure_stage)


def before_first_write() -> None:
    """Call once before the task's first write. Log it only when nothing has been written yet."""
    _marker("none_confirmed", "pre_write")


def write_started() -> None:
    """Call right before the task starts writing: from here on a failure may leave a partial write."""
    _marker("partial_possible", "mid_write")


def write_committed() -> None:
    """Call right after the write has fully committed."""
    _marker("committed", "post_write")


@contextmanager
def writing() -> Iterator[None]:
    """Wrap the write: marks it started, and committed only if the block finishes without an exception."""
    write_started()
    yield
    write_committed()
