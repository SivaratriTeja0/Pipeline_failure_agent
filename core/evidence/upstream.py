"""Declared upstream dependencies (Phase 2.6, SPEC L1 as written): finding the upstream run for the same date.

SPEC L1 counts an upstream observation as DIRECT cause-cleared evidence only for a declared dependency: an upstream
task in the DAG's own graph, or a dependency the owner declared at registration. For a dependency on another DAG,
the upstream run that matters is the one for the same date as the failed run (Airflow's ExternalTaskSensor default:
the same logical date). Dates are compared like with like, as in SPEC L10: logical_date with logical_date, else
run_after with run_after. A run whose date cannot be compared never matches.

This module only matches dates. The adapter reads the runs (GET only) and records what it found; the deterministic
cause-cleared check (core/remediation/classification.py) still decides what counts.
"""

from pydantic import BaseModel, Field

from core.remediation.fix_confirmation import RunDates

UPSTREAM_RUNS_READ = 25  # at most this many recent runs of a declared upstream DAG are read


class SameDateMatch(BaseModel):
    runs: list[RunDates] = Field(default_factory=list)  # every run for the same date, newest first as given
    date_source: str | None = None                     # "logical_date" | "run_after"
    date: str | None = None
    reason: str

    @property
    def run(self) -> RunDates | None:
        return self.runs[0] if self.runs else None


def _pair(failed: RunDates, other: RunDates) -> tuple[str, object, object] | None:
    if failed.logical_date is not None and other.logical_date is not None:
        return "logical_date", failed.logical_date, other.logical_date
    if failed.run_after is not None and other.run_after is not None:
        return "run_after", failed.run_after, other.run_after
    return None


def same_date_run(failed: RunDates, runs: list[RunDates]) -> SameDateMatch:
    """The runs whose date equals the failed run's, compared like with like."""
    matched: list[RunDates] = []
    source: str | None = None
    date: str | None = None
    for run in runs:
        pair = _pair(failed, run)
        if pair is not None and pair[1] == pair[2]:
            matched.append(run)
            source, date = pair[0], pair[1].isoformat()  # type: ignore[attr-defined]
    if matched:
        return SameDateMatch(runs=matched, date_source=source, date=date,
                             reason=f"{len(matched)} run(s) for the same {source} {date}")
    wanted = (f"logical_date {failed.logical_date.isoformat()}" if failed.logical_date is not None
              else f"run_after {failed.run_after.isoformat()}" if failed.run_after is not None
              else "date (the failed run's date is unreadable)")
    return SameDateMatch(reason=f"no run for the same {wanted} among the {len(runs)} most recent run(s) read")
