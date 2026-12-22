"""Wait and propose again (SPEC Z4.1). Deterministic; reads nothing and executes nothing.

Some failures are reruns waiting for a cause to clear: an overlapping run still active, an upstream task not yet
succeeded, a transient network or infrastructure failure with no cause-cleared evidence yet. Instead of handing
them to a person at once, the incident waits in AWAITING_CAUSE_CLEARED while read-only re-checks look for
cause-cleared evidence (SPEC L1). This module decides:

- whether a diagnosis may wait at all (``waiting_for``), and what it waits for, in plain words;
- what one re-check found (``assess_wait``): CLEARED (a new investigation cycle may propose a plan, which still
  needs its own approval), STILL_WAITING, or ENDED (the window is over, or the run changed outside the agent:
  a person decides).

Waiting never approves, plans or executes anything.
"""

from datetime import datetime, timedelta
from enum import Enum

from pydantic import BaseModel, Field

from core.models.evidence import EvidenceItem
from core.remediation.classification import check_cause_cleared, is_automatable_category
from core.taxonomy.categories import FailureCategory

FC = FailureCategory

# The two classification rows (SPEC L1) that describe a rerun held back only by a cause that may still clear.
WAITABLE_RULES = frozenset({"L1.concurrency_active", "L1.cause_not_cleared"})

WAIT_OVERLAP = "the overlapping run of this pipeline to reach a terminal state"
WAIT_UPSTREAM = "the upstream task this task depends on to succeed"
WAIT_TRANSIENT = ("evidence that the cause has cleared: a later success of this task, or of other tasks on the same "
                  "pool or connection")


def waiting_for(*, category: FailureCategory, subcategory: str | None, rule: str, fix_attested: bool,
                plan_possible: bool) -> str | None:
    """What the incident waits for, or None when it may not wait.

    Only a rerun-type failure may wait, and only when the classification held it back for a cause that may still
    clear (an overlapping run still active, or no cause-cleared evidence yet). A manual-fix category never waits
    here (it has its own fix-confirmation loop, SPEC L10), and neither does a failure for which no plan could be
    built anyway (no executor, or no deterministic selection): waiting would lead nowhere.
    """
    if not plan_possible or fix_attested or rule not in WAITABLE_RULES:
        return None
    if not is_automatable_category(category, subcategory):
        return None  # L1.concurrency_active is reached only for CONCURRENCY, which is always automatable
    return waiting_text(category)


def waiting_text(category: FailureCategory) -> str:
    """What an incident of this category waits for, in plain words. Depends on the category alone, so the
    diagnosis and every later re-check say the same."""
    if category is FC.CONCURRENCY:
        return WAIT_OVERLAP
    if category is FC.UPSTREAM_DEPENDENCY:
        return WAIT_UPSTREAM
    return WAIT_TRANSIENT


class WaitVerdict(str, Enum):
    CLEARED = "CLEARED"
    STILL_WAITING = "STILL_WAITING"
    ENDED = "ENDED"


class WaitCheck(BaseModel):
    """One re-check while waiting. Field names match the fix re-check's, so both read the same on screen."""

    verdict: WaitVerdict
    summary: str
    looked_for: str = ""
    found: str = ""
    checked: list[str] = Field(default_factory=list)
    still_unknown: list[str] = Field(default_factory=list)
    evidence_ids: list[str] = Field(default_factory=list)
    waiting_since: datetime | None = None
    wait_until: datetime | None = None


def assess_wait(*, category: FailureCategory, waiting: str, fresh: list[EvidenceItem], failure_time: datetime | None,
                run_still_failed: bool | None, waiting_since: datetime | None, now: datetime,
                window: timedelta) -> WaitCheck:
    """Judge fresh read-only evidence collected while waiting.

    In this order: the window (counted from the first time the incident started waiting, so a re-investigation
    that waits again never extends it) -> ENDED; the run no longer failed (someone changed it outside the agent)
    -> ENDED; the run state unreadable -> STILL_WAITING (nothing is concluded from what cannot be read); accepted
    cause-cleared evidence (SPEC L1, the same check as at diagnosis) -> CLEARED; otherwise STILL_WAITING.
    An unknown start of the wait counts as already over (fail closed).
    """
    until = waiting_since + window if waiting_since is not None else None
    base = {"looked_for": f"Waiting for {waiting}.", "waiting_since": waiting_since, "wait_until": until,
            "checked": sorted({e.provenance.tool for e in fresh})}
    if waiting_since is None or now >= until:
        hours = window.total_seconds() / 3600
        return WaitCheck(verdict=WaitVerdict.ENDED, **base,
                         summary=(f"Stopped waiting: no evidence that the cause cleared within {hours:g} hour(s). "
                                  "A person decides what to do."),
                         found="The waiting window is over.")
    if run_still_failed is False:
        return WaitCheck(verdict=WaitVerdict.ENDED, **base,
                         summary=("Stopped waiting: the run is no longer in a failed state, so it was changed outside "
                                  "the agent. A person decides what to do; nothing was re-run by the agent."),
                         found="The run is no longer failed.")
    if run_still_failed is None:
        return WaitCheck(verdict=WaitVerdict.STILL_WAITING, **base,
                         summary="Still waiting: the run's state could not be read, so nothing was concluded.",
                         found="The run's state could not be read.", still_unknown=["run state"])
    candidates = [e for e in fresh if e.metadata.get("cause_cleared_candidate")]
    cleared = check_cause_cleared(category, candidates, failure_time)
    if cleared.cleared:
        return WaitCheck(verdict=WaitVerdict.CLEARED, **base, evidence_ids=cleared.accepted_ids,
                         summary=("The cause appears to have cleared. The failure is being investigated again; any "
                                  "rerun it proposes still needs a person's approval."),
                         found=f"Cause-cleared evidence: {', '.join(cleared.accepted_ids)}.")
    return WaitCheck(verdict=WaitVerdict.STILL_WAITING, **base,
                     summary=f"Still waiting for {waiting}. Nothing was re-run.",
                     found="No evidence yet that the cause cleared.")
