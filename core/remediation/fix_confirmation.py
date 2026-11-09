"""Deterministic re-check after "I applied the fix" (Phase 7, X4; spec L10).

An engineer's attestation is user-provided evidence (MEDIUM reliability), never proof. After it, fresh
read-only evidence is collected and judged here:

- CONFIRMED  - fresh evidence shows the cause cleared for this failure category (for a manual fix: the same
               task succeeded in a later run, and the newest later run did not fail);
- REFUTED    - the same task failed again after the failure with the same error signal;
- UNCONFIRMED - nothing fresh says either way (e.g. no later run yet).

Only CONFIRMED lets the incident go on to a full re-investigation, which may then propose a rerun plan
that needs its own approval. This module only reads evidence; it executes nothing.
"""

from collections.abc import Mapping
from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

from core.evidence.conventions import CAUSE_CLEARED_CANDIDATE, FIX_ATTESTATION, LATER_TASK_RUNS
from core.models.enums import TemporalLabel
from core.models.evidence import EvidenceItem
from core.models.remediation import PlanCondition
from core.remediation.classification import check_cause_cleared
from core.taxonomy.categories import FailureCategory

# ----------------------------------------------------------------------------- run dates (SPEC L10)


class RunDates(BaseModel):
    """The dates of one run as the platform reports them. ``logical_date`` is the interval the run processes;
    ``run_after`` is when it became due (Airflow 3 reports no logical date for manual runs)."""

    dag_run_id: str
    run_type: str | None = None
    logical_date: datetime | None = None
    run_after: datetime | None = None


class DateComparison(BaseModel):
    counts: bool
    reason: str
    date_source: str | None = None  # "logical_date" | "run_after"; None when unreadable
    later_date: datetime | None = None
    failed_date: datetime | None = None


def compare_run_dates(failed: RunDates | None, later: RunDates | None) -> DateComparison:
    """SPEC L10: a later run counts only if its date is on or after the failed run's, compared like with like
    (logical_date with logical_date, else run_after with run_after). Anything else is unreadable and does not count."""
    if failed is None or later is None:
        return DateComparison(counts=False, reason="date unreadable: the run could not be read")
    if failed.logical_date is not None and later.logical_date is not None:
        source, failed_date, later_date = "logical_date", failed.logical_date, later.logical_date
    elif failed.run_after is not None and later.run_after is not None:
        source, failed_date, later_date = "run_after", failed.run_after, later.run_after
    else:
        return DateComparison(counts=False, reason=(f"date unreadable: {later.dag_run_id} and the failed run have "
                                                    "no comparable date (logical_date on both, or run_after on both)"))
    if later_date >= failed_date:
        return DateComparison(counts=True, reason=f"{source} on or after the failed run's", date_source=source,
                              later_date=later_date, failed_date=failed_date)
    return DateComparison(counts=False, date_source=source, later_date=later_date, failed_date=failed_date,
                          reason=(f"older interval: {later.run_type or 'run'} {later.dag_run_id} has {source} "
                                  f"{later_date.isoformat()}, before the failed run's {failed_date.isoformat()}"))


FIX_CONFIRMED_CONDITION_ID = "cond-L10-fix-confirmed"
FIX_CONFIRMED_SOURCE_RULE = "L10.fix_confirmation"


def fix_confirmation_condition(confirming: Mapping[str, Any]) -> PlanCondition:
    """The approver condition for a rerun that rests on a fix confirmed by a later run (SPEC L10). Code-worded and
    deterministic: built only from the confirming run's id, type, date source and dates."""
    source = confirming["date_source"]
    return PlanCondition(
        condition_id=FIX_CONFIRMED_CONDITION_ID, source_rule=FIX_CONFIRMED_SOURCE_RULE,
        text=(f"The later run {confirming['dag_run_id']} ({confirming.get('run_type') or 'run'}, {source} "
              f"{confirming['date']}) confirms the fix, not the original interval ({source} "
              f"{confirming['failed_date']}); re-running the failed run processes that interval again."))


class FixVerdict(str, Enum):
    CONFIRMED = "CONFIRMED"
    REFUTED = "REFUTED"
    UNCONFIRMED = "UNCONFIRMED"


class FixCheck(BaseModel):
    verdict: FixVerdict
    summary: str
    looked_for: str = ""  # exactly what the re-check searched Airflow for
    found: str = ""       # exactly what it found
    checked: list[str] = Field(default_factory=list)
    still_unknown: list[str] = Field(default_factory=list)
    evidence_ids: list[str] = Field(default_factory=list)


def assess_fix(*, category: FailureCategory, task_id: str | None, original_signals: set[str],
               fresh: list[EvidenceItem], failure_time: datetime | None, run_still_failed: bool | None) -> FixCheck:
    """Judge fresh evidence collected after an attestation. ``original_signals`` are the normalized
    signal values of the original failure (e.g. {"SCHEMA_COLUMN_MISMATCH"})."""
    task = task_id or "the failed task"
    since = f"the failure ({failure_time.isoformat(timespec='minutes')})" if failure_time else "the failure"
    looked_for = (f"A run of {task} in this DAG that started after {since} and succeeded, for the same or a later "
                  f"interval than the failed run, with no newer run of {task} failing again.")
    candidates = [e for e in fresh if e.metadata.get(FIX_ATTESTATION) is not True]
    later = [e for e in candidates if isinstance(e.metadata.get(LATER_TASK_RUNS), dict)]
    checked: list[str] = []
    unknown: list[str] = []
    repeated: list[str] = []
    successes = 0
    not_counted: list[str] = []  # later successes that do not count (older interval, unreadable date), with why
    confirming: Mapping[str, Any] | None = None
    for item in later:
        info = item.metadata[LATER_TASK_RUNS]
        successes += int(info.get("successes", 0))
        failures = info.get("failures") or []
        checked.append(f"Later runs of {task} in Airflow: {info.get('successes', 0)} succeeded with a date on or "
                       f"after the failed run's, {len(failures)} failed ({item.evidence_id}).")
        not_counted += [str(n.get("reason")) for n in info.get("not_counted") or []]
        confirming = confirming or info.get("confirming_run")
        if item.metadata.get(CAUSE_CLEARED_CANDIDATE) is True:
            continue  # SPEC L10: the newest later run succeeded, so an older repeat of the error refutes nothing
        for failure in failures:
            if original_signals and set(failure.get("signals") or []) & original_signals:
                repeated.append(f"run {failure.get('dag_run_id')} (try {failure.get('try_number')})")
    if not later:
        checked.append(f"Looked for later runs of {task} in Airflow: none since the failure.")
    if run_still_failed is True:
        checked.append("The original run is still failed, so it can be re-run once the fix is confirmed.")
    elif run_still_failed is False:
        checked.append("The original run is no longer failed (someone re-ran or changed it in Airflow).")
    else:
        unknown.append("The state of the original run could not be read.")

    cleared = check_cause_cleared(category, [e for e in candidates if e.metadata.get("cause_cleared_candidate")],
                                  failure_time)
    failed_later = sum(len(item.metadata[LATER_TASK_RUNS].get("failures") or []) for item in later)
    if successes or failed_later:
        found = f"{successes} later run(s) of {task} succeeded and {failed_later} failed since {since}."
    elif not_counted:
        found = (f"{len(not_counted)} later run(s) of {task} succeeded but do not count: "
                 f"{'; '.join(not_counted)}.")
    else:
        found = f"No run of {task} newer than {since} yet."
    if not_counted and (successes or failed_later):
        unknown.append(f"Not counted: {'; '.join(not_counted)}.")
    if repeated and not cleared.cleared:
        return FixCheck(verdict=FixVerdict.REFUTED, looked_for=looked_for, found=found, checked=checked,
                        still_unknown=unknown,
                        evidence_ids=[e.evidence_id for e in later],
                        summary=(f"The same error appeared again in {', '.join(repeated)}, so the fix does not seem "
                                 "to have worked yet. Check the change, then Re-check."))
    if cleared.cleared:
        which = (f"run {confirming['dag_run_id']} ({confirming.get('run_type') or 'run'}, {confirming['date_source']} "
                 f"{confirming['date']})" if confirming else "a later run")
        return FixCheck(verdict=FixVerdict.CONFIRMED, looked_for=looked_for, found=found, checked=checked,
                        still_unknown=unknown,
                        evidence_ids=cleared.accepted_ids,
                        summary=(f"Confirmed from Airflow: {task} succeeded in {which} after the failure "
                                 f"({', '.join(cleared.accepted_ids)}). That confirms the fix, not the original "
                                 "interval. The original failed run can now be considered for a rerun, which needs "
                                 "your approval."))
    stale = [e for e in later if e.temporal_label is TemporalLabel.STALE and e.metadata.get(LATER_TASK_RUNS, {})
             .get("successes")]
    if successes and stale:
        newest = max((e.timestamp for e in stale if e.timestamp), default=None)
        when = f" (the newest on {newest.date().isoformat()})" if newest else ""
        unknown.append(f"{task} succeeded in later run(s){when}, but they are too old to show that the cause is "
                       f"cleared now. A fresh run of {task} is needed: trigger a test run in Airflow (this agent "
                       "cannot trigger runs) or wait for the next scheduled run, then click Re-check.")
    elif successes and not cleared.cleared:
        unknown.append("A later run succeeded but is not usable as proof (for example it is older than the "
                       "failure, or a newer run failed again).")
    if not (successes and stale):
        unknown.append(f"No run of {task} has succeeded since the failure that can be counted. Trigger a test run "
                       "of this task in Airflow (this agent cannot trigger runs), or wait for the next scheduled run, "
                       "then click Re-check.")
    return FixCheck(verdict=FixVerdict.UNCONFIRMED, looked_for=looked_for, found=found, checked=checked,
                    still_unknown=unknown, evidence_ids=[e.evidence_id for e in later],
                    summary=(f"Not confirmed yet: {found} Nothing was changed and nothing will be re-run until a "
                             "later run succeeds and you approve a rerun."))
