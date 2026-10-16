"""Declared check tasks at verification (SPEC L9a). A pure judgement over one run snapshot.

For each declaration, from the snapshot of the failed run taken after the dispatch:

  NOT_REQUIRED  no covered task is in the cleared set: the clear did not touch what the check covers.
  ABSENT        the declaration does not count (revoked, expired, policy or graph changed ...); says why.
  PASSED        the check's instance ran again after the dispatch and succeeded.
  FAILED        it ran again after the dispatch and reached failed or upstream_failed.
  PENDING       anything else: skipped (never success), still running, unreadable, or not run again since the
                dispatch (including a check task the plan did not enumerate). Verification is then INCONCLUSIVE.

"Ran again after the dispatch": an enumerated instance whose try number rose above the plan's; an instance outside the
plan only when, by Airflow's own timestamps, it started after every cleared covered task's rerun ended (never the
agent's clock, which may be skewed against Airflow's). A success from before the dispatch never counts.
A passing check shows only that the owner's own check passed; it never proves the data is correct.
Each verdict records the declaration id and policy digest it used.
"""

from enum import Enum

from pydantic import BaseModel, Field

from core.remediation.selector import RunSnapshot
from core.safety.check_declaration import CheckValidity, declarer_and_day

CHECK_CAVEAT = "a passing check does not prove data correctness"
FAILED_STATES = frozenset({"failed", "upstream_failed"})


class CheckOutcome(str, Enum):
    NOT_REQUIRED = "NOT_REQUIRED"
    ABSENT = "ABSENT"
    PASSED = "PASSED"
    FAILED = "FAILED"
    PENDING = "PENDING"


class CheckVerdict(BaseModel):
    check_task: str
    covered_task_ids: list[str] = Field(default_factory=list)
    outcome: CheckOutcome
    reason: str
    declared_by: str | None = None
    declared_on: str | None = None
    declaration_id: str | None = None
    policy_digest: str | None = None

    @property
    def line(self) -> str:
        """The verification result's wording for this check."""
        who = f" (declared by {self.declared_by} on {self.declared_on})" if self.declared_by else ""
        if self.outcome is CheckOutcome.PASSED:
            return f"a declared check task succeeded: {self.check_task}{who}"
        if self.outcome is CheckOutcome.FAILED:
            return f"a declared check task failed: {self.check_task}{who}: {self.reason}"
        return f"declared check task {self.check_task}: {self.reason}"


def _reruns_ended(covered: list[str], enumerated_tries: dict[str, int], live: dict) -> list | None:
    """Airflow's end times of the cleared covered tasks' reruns, or None while any has not finished a new try."""
    ends = []
    for task in covered:
        ti = live.get(task)
        if (ti is None or ti.end_date is None or (ti.try_number or 0) <= enumerated_tries.get(task, 0)
                or ti.state not in ("success", "failed", "upstream_failed", "skipped")):
            return None
        ends.append(ti.end_date)
    return ends


def judge_checks(validities: list[CheckValidity], *, cleared: set[str], enumerated_tries: dict[str, int],
                 snapshot: RunSnapshot) -> list[CheckVerdict]:
    """One verdict per declaration. ``cleared`` = task ids the plan cleared; ``enumerated_tries`` = each enumerated
    task's try number in the plan. Only Airflow's own try numbers and timestamps are compared."""
    live = {ti.task_id: ti for ti in snapshot.task_instances if ti.map_index is None}
    verdicts: list[CheckVerdict] = []
    for validity in validities:
        d = validity.declaration
        if d is None:
            continue
        who, day = declarer_and_day(d)
        base = {"check_task": d.task_id, "covered_task_ids": list(d.covered_task_ids), "declared_by": who,
                "declared_on": day, "declaration_id": d.declaration_id, "policy_digest": d.policy_digest}
        if not cleared & set(d.covered_task_ids):
            verdicts.append(CheckVerdict(**base, outcome=CheckOutcome.NOT_REQUIRED,
                                         reason="no covered task was cleared, so the check is not required"))
            continue
        if not validity.valid:
            verdicts.append(CheckVerdict(**base, outcome=CheckOutcome.ABSENT, reason=validity.reason))
            continue
        ti = live.get(d.task_id)
        if ti is None or ti.state is None:
            verdicts.append(CheckVerdict(**base, outcome=CheckOutcome.PENDING,
                                         reason="the check task's instance in this run could not be read"))
            continue
        if ti.state == "skipped":  # before "ran again": a skip by trigger rule keeps its try number (real Airflow)
            verdicts.append(CheckVerdict(**base, outcome=CheckOutcome.PENDING,
                                         reason="was skipped, and a skipped check never counts as success"))
            continue
        if d.task_id in enumerated_tries:
            ran_again = (ti.try_number or 0) > enumerated_tries[d.task_id]
        else:
            ends = _reruns_ended(sorted(cleared & set(d.covered_task_ids)), enumerated_tries, live)
            ran_again = ends is not None and ti.start_date is not None and ti.start_date > max(ends)
        if not ran_again:
            reason = ("has not run again since the dispatch, so an earlier result does not count"
                      if d.task_id in enumerated_tries else
                      "is not in the plan and has not run again since the dispatch, so it cannot confirm the data "
                      "(an earlier result does not count)")
            verdicts.append(CheckVerdict(**base, outcome=CheckOutcome.PENDING, reason=reason))
        elif ti.state == "success":
            verdicts.append(CheckVerdict(**base, outcome=CheckOutcome.PASSED, reason="succeeded after the dispatch"))
        elif ti.state in FAILED_STATES:
            verdicts.append(CheckVerdict(**base, outcome=CheckOutcome.FAILED,
                                         reason=f"{ti.state} after the dispatch (try {ti.try_number})"))
        else:
            verdicts.append(CheckVerdict(**base, outcome=CheckOutcome.PENDING, reason=f"is still {ti.state}"))
    return verdicts
