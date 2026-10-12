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

from datetime import datetime
from enum import Enum

from pydantic import BaseModel, Field

from core.evidence.conventions import FIX_ATTESTATION, LATER_TASK_RUNS
from core.models.evidence import EvidenceItem
from core.remediation.classification import check_cause_cleared
from core.taxonomy.categories import FailureCategory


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
    looked_for = (f"A run of {task} in this DAG that started after {since} and succeeded, with no newer run of "
                  f"{task} failing again.")
    candidates = [e for e in fresh if e.metadata.get(FIX_ATTESTATION) is not True]
    later = [e for e in candidates if isinstance(e.metadata.get(LATER_TASK_RUNS), dict)]
    checked: list[str] = []
    unknown: list[str] = []
    repeated: list[str] = []
    successes = 0
    for item in later:
        info = item.metadata[LATER_TASK_RUNS]
        successes += int(info.get("successes", 0))
        failures = info.get("failures") or []
        checked.append(f"Later runs of {task} in Airflow: {info.get('successes', 0)} succeeded, {len(failures)} "
                       f"failed ({item.evidence_id}).")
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
    found = (f"No run of {task} newer than {since} yet." if not later or (not successes and not failed_later)
             else f"{successes} later run(s) of {task} succeeded and {failed_later} failed since {since}.")
    if repeated and not cleared.cleared:
        return FixCheck(verdict=FixVerdict.REFUTED, looked_for=looked_for, found=found, checked=checked,
                        still_unknown=unknown,
                        evidence_ids=[e.evidence_id for e in later],
                        summary=(f"The same error appeared again in {', '.join(repeated)}, so the fix does not seem "
                                 "to have worked yet. Check the change, then Re-check."))
    if cleared.cleared:
        return FixCheck(verdict=FixVerdict.CONFIRMED, looked_for=looked_for, found=found, checked=checked,
                        still_unknown=unknown,
                        evidence_ids=cleared.accepted_ids,
                        summary=(f"Confirmed from Airflow: {task} succeeded in a later run after the failure "
                                 f"({', '.join(cleared.accepted_ids)}). The original failed run can now be considered "
                                 "for a rerun, which needs your approval."))
    if successes and not cleared.cleared:
        unknown.append("A later run succeeded but is not usable as proof (for example it is older than the "
                       "failure, or a newer run failed again).")
    unknown.append(f"No run of {task} has succeeded since the failure. Trigger a test run of this task in Airflow "
                   "(this agent cannot trigger runs), or wait for the next scheduled run, then click Re-check.")
    return FixCheck(verdict=FixVerdict.UNCONFIRMED, looked_for=looked_for, found=found, checked=checked,
                    still_unknown=unknown, evidence_ids=[e.evidence_id for e in later],
                    summary=(f"Not confirmed yet: {found} Nothing was changed and nothing will be re-run until a "
                             "later run succeeds and you approve a rerun."))
