"""SPEC Z4.1 / I30: wait and propose again.

A rerun held back only by a cause that may still clear (an overlapping run still active, an upstream task not yet
succeeded, a transient problem with no cause-cleared evidence yet) waits in AWAITING_CAUSE_CLEARED:

- AWAITING_CAUSE_CLEARED never executes anything, and can never reach approval or execution directly;
- re-checks are read-only and audited, by a HUMAN ENGINEER or ADMIN (Re-check) or the sweeper (SYSTEM);
- a cleared cause leads to a new diagnosis whose plan still needs a person's approval;
- the window ends in MANUAL_FIX_REQUIRED, with a code-written card and a notice; so does a run changed outside the
  agent; an unreadable run concludes nothing.
"""

from datetime import datetime, timedelta, timezone

import pytest

from api.auto_recheck import WaitRechecker
from core.config import ConfigurationError, Settings
from core.models.enums import AuditEventType, IncidentState
from core.models.evidence import EvidenceItem, Provenance
from core.models.enums import EvidenceCategory, Reliability, Sensitivity, TemporalLabel
from core.remediation.solution_card import WAITING_ENDED_HEADLINE
from core.remediation.state_machine import TRANSITIONS
from core.remediation.waiting import (WAIT_OVERLAP, WAIT_TRANSIENT, WAIT_UPSTREAM, WaitVerdict, assess_wait,
                                      waiting_for)
from core.taxonomy.categories import FailureCategory as FC
from tests.integration.test_guided_fix import RUN, card_of, concluded, diagnose, guided_api, mutating_after_setup

OVERLAPPING = "manual__2026-10-09T00:01:00+00:00"
S = IncidentState


# ----------------------------------------------------------------------------- which diagnoses may wait


@pytest.mark.parametrize("category, subcategory, rule, attested, possible, expected", [
    (FC.CONCURRENCY, "overlapping_run", "L1.concurrency_active", False, True, WAIT_OVERLAP),
    (FC.CONCURRENCY, None, "L1.cause_not_cleared", False, True, WAIT_OVERLAP),
    (FC.UPSTREAM_DEPENDENCY, "upstream_failed", "L1.cause_not_cleared", False, True, WAIT_UPSTREAM),
    (FC.NETWORK_CONNECTIVITY, "connection_refused", "L1.cause_not_cleared", False, True, WAIT_TRANSIENT),
    (FC.INFRASTRUCTURE, "node_loss", "L1.cause_not_cleared", False, True, WAIT_TRANSIENT),
    # never waits: not a transient subcategory, a manual category, unsafe, low confidence, attested, no plan possible
    (FC.INFRASTRUCTURE, "disk_full", "L1.cause_not_cleared", False, True, None),
    (FC.SOURCE_SCHEMA_DRIFT, "column_missing", "L1.manual_category", False, True, None),
    (FC.NETWORK_CONNECTIVITY, None, "L1.rerun_unsafe", False, True, None),
    (FC.NETWORK_CONNECTIVITY, None, "L1.low_remediation_confidence", False, True, None),
    (FC.CODE_LOGIC_BUG, None, "L1.cause_not_cleared", True, True, None),
    (FC.NETWORK_CONNECTIVITY, None, "L1.cause_not_cleared", False, False, None),
    (FC.OTHER_UNKNOWN, None, "L1.unknown_failure", False, True, None),
])
def test_only_a_rerun_held_back_by_a_cause_that_may_clear_waits(category, subcategory, rule, attested, possible,
                                                                expected):
    assert waiting_for(category=category, subcategory=subcategory, rule=rule, fix_attested=attested,
                       plan_possible=possible) == expected


def test_awaiting_cause_cleared_can_never_reach_approval_or_execution_directly():
    allowed = TRANSITIONS[S.AWAITING_CAUSE_CLEARED]
    assert allowed == {S.RE_INVESTIGATING, S.MANUAL_FIX_REQUIRED, S.RESOLVED, S.ESCALATED, S.SUPERSEDED}
    for target in (S.PLAN_PROPOSED, S.AWAITING_APPROVAL, S.APPROVED, S.POLICY_VALIDATING, S.REVALIDATING,
                   S.EXECUTING, S.VERIFYING):
        assert target not in allowed
    assert S.AWAITING_CAUSE_CLEARED in TRANSITIONS[S.DIAGNOSED]


# ----------------------------------------------------------------------------- one re-check (pure)

T0 = datetime(2026, 10, 9, 1, 0, tzinfo=timezone.utc)
WINDOW = timedelta(hours=24)
FAILED_AT = datetime(2026, 10, 8, 23, 50, tzinfo=timezone.utc)


def _finished_overlap(collected: datetime) -> EvidenceItem:
    return EvidenceItem(
        evidence_id="ev-overlap", category=EvidenceCategory.RUN_HISTORY, source="airflow:dag_runs:overlapping",
        platform="airflow", timestamp=collected - timedelta(minutes=1), execution_id="run-1",
        description="1 other run overlapped; 1 has reached a terminal state", value=[], reliability=Reliability.HIGH,
        sensitivity=Sensitivity.INTERNAL, temporal_label=TemporalLabel.CURRENT,
        provenance=Provenance(adapter="airflow", capability="run_history", tool="get_run_history", source="x",
                              collected_at=collected, investigation_cycle=2),
        metadata={"cause_cleared_candidate": True, "cause_cleared_basis": "DIRECT",
                  "cause_cleared_for": ["CONCURRENCY"]})


def _assess(now: datetime, *, fresh=(), run_still_failed=True, since=T0):
    return assess_wait(category=FC.CONCURRENCY, waiting=WAIT_OVERLAP, fresh=list(fresh), failure_time=FAILED_AT,
                       run_still_failed=run_still_failed, waiting_since=since, now=now, window=WINDOW)


def test_the_window_ends_exactly_at_its_limit_and_an_unknown_start_counts_as_over():
    assert _assess(T0 + WINDOW - timedelta(seconds=1)).verdict is WaitVerdict.STILL_WAITING
    late = T0 + WINDOW
    assert _assess(late).verdict is WaitVerdict.ENDED
    # even with cause-cleared evidence: the window is checked first, so waiting is always bounded
    assert _assess(late, fresh=[_finished_overlap(late)]).verdict is WaitVerdict.ENDED
    assert _assess(T0, since=None).verdict is WaitVerdict.ENDED


def test_a_run_changed_outside_the_agent_ends_waiting_and_an_unreadable_run_concludes_nothing():
    now = T0 + timedelta(hours=1)
    assert _assess(now, run_still_failed=False).verdict is WaitVerdict.ENDED
    unreadable = _assess(now, fresh=[_finished_overlap(now)], run_still_failed=None)
    assert unreadable.verdict is WaitVerdict.STILL_WAITING and unreadable.still_unknown == ["run state"]
    cleared = _assess(now, fresh=[_finished_overlap(now)])
    assert cleared.verdict is WaitVerdict.CLEARED and cleared.evidence_ids == ["ev-overlap"]


@pytest.mark.parametrize("env", [{"WAIT_RECHECK_FOR_HOURS": "0"}, {"WAIT_RECHECK_FOR_HOURS": "-3"},
                                 {"WAIT_RECHECK_MINUTES": "-1"}, {"WAIT_RECHECK_MINUTES": "ten"}])
def test_bad_wait_settings_stop_startup(env):
    with pytest.raises(ConfigurationError):
        Settings.from_env(env)


def test_wait_settings_default_to_ten_minutes_and_a_day():
    s = Settings.from_env({})
    assert (s.wait_recheck_minutes, s.wait_recheck_for_hours) == (10, 24)
    assert Settings.from_env({"WAIT_RECHECK_MINUTES": "0"}).wait_recheck_minutes == 0  # only the Re-check button


# ----------------------------------------------------------------------------- end to end, through the API


def overlap_api():
    api, _ = guided_api(provider=concluded("CONCURRENCY", "overlapping_run"))
    api.state.dag_runs.append({
        "dag_id": "sales_etl", "dag_run_id": OVERLAPPING, "run_type": "manual",
        "logical_date": "2026-10-09T00:01:00+00:00", "start_date": "2026-10-09T00:01:00+00:00",
        "state": "running", "end_date": None, "external_trigger": True})
    return api, diagnose(api)


def finish_overlap(api) -> None:
    for run in api.state.dag_runs:
        if run["dag_run_id"] == OVERLAPPING:
            run.update(state="success", end_date=api.clock().isoformat())
    api.clock.advance(60)


def events(api, incident_id, kind):
    return [e for e in api.container.audit_store.for_incident(incident_id) if e.event_type is kind]


def test_an_active_overlapping_run_waits_says_so_and_nothing_runs():
    api, incident_id = overlap_api()
    solution = card_of(api, incident_id)
    assert solution["incident_state"] == "AWAITING_CAUSE_CLEARED"
    card = solution["card"]
    assert card["waiting_for"] == WAIT_OVERLAP and "the agent is waiting" in card["headline"]
    assert card["primary_action"] == {"label": "Re-check", "endpoint": f"/incidents/{incident_id}/recheck",
                                      "method": "POST"}
    assert card["what_happens_if_accepted"].startswith("Nothing yet: I am waiting for")
    assert card["suggested_change"] is None and solution["plan"] is None
    assert api.get(f"/incidents/{incident_id}/remediation").json()["plans"] == []
    assert mutating_after_setup(api) == []


def test_wait_recheck_is_read_only_audited_and_only_for_a_human_engineer_or_admin():
    api, incident_id = overlap_api()
    for who in ("human-viewer", "carol", "service-engineer"):
        assert api.post(f"/incidents/{incident_id}/recheck", who=who).status_code == 403, who
    api.clock.advance(600)
    r = api.post(f"/incidents/{incident_id}/recheck", who="human-engineer")
    assert r.status_code == 200, r.text
    assert r.json()["incident_state"] == "AWAITING_CAUSE_CLEARED"
    assert r.json()["check"]["verdict"] == "STILL_WAITING"
    done = events(api, incident_id, AuditEventType.CAUSE_RECHECK_COMPLETED)
    assert [e.actor for e in done] == ["HUMAN:human-engineer"]
    assert done[0].payload["verdict"] == "STILL_WAITING"
    assert mutating_after_setup(api) == []


def test_a_cleared_cause_is_diagnosed_again_and_its_plan_still_needs_approval():
    api, incident_id = overlap_api()
    finish_overlap(api)
    r = api.post(f"/incidents/{incident_id}/recheck", who="human-engineer")
    assert r.json()["check"]["verdict"] == "CLEARED"
    assert r.json()["incident_state"] == "AWAITING_APPROVAL"
    plans = api.get(f"/incidents/{incident_id}/remediation").json()["plans"]
    assert len(plans) == 1 and plans[0]["plan"]["approval_status"] == "PENDING"
    assert plans[0]["plan"]["execution_status"] == "NOT_EXECUTED"
    assert events(api, incident_id, AuditEventType.APPROVAL_GRANTED) == []
    assert mutating_after_setup(api) == []  # nothing is cleared until a person approves


def test_the_window_end_hands_the_incident_to_a_person_with_a_code_written_card_and_a_notice():
    api, incident_id = overlap_api()
    api.clock.advance(24 * 3600)
    r = api.post(f"/incidents/{incident_id}/recheck", who="human-engineer")
    assert r.json()["check"]["verdict"] == "ENDED"
    assert r.json()["incident_state"] == "MANUAL_FIX_REQUIRED"
    card = card_of(api, incident_id)["card"]
    assert card["headline"] == WAITING_ENDED_HEADLINE and card["waiting_for"] is None
    assert card["llm_written"] == [] and card["primary_action"] is None
    assert any(n.title == "Stopped waiting for the cause to clear: a person decides" for n in api.console.sent)
    assert mutating_after_setup(api) == []


def test_a_run_changed_outside_the_agent_stops_waiting():
    api, incident_id = overlap_api()
    for run in api.state.dag_runs:
        if run["dag_run_id"] == RUN:
            run["state"] = "success"
    r = api.post(f"/incidents/{incident_id}/recheck", who="human-engineer")
    assert r.json()["check"]["verdict"] == "ENDED"
    assert r.json()["incident_state"] == "MANUAL_FIX_REQUIRED"
    assert mutating_after_setup(api) == []


def test_the_wait_sweeper_only_rechecks_waiting_incidents_and_never_approves_or_executes():
    api, incident_id = overlap_api()
    sweeper = WaitRechecker(api.container, interval_minutes=10)
    assert sweeper.sweep_once() == [{"incident_id": incident_id, "verdict": "STILL_WAITING",
                                     "incident_state": "AWAITING_CAUSE_CLEARED"}]
    system = [e for e in events(api, incident_id, AuditEventType.CAUSE_RECHECK_COMPLETED) if e.actor == "SYSTEM"]
    assert len(system) == 1 and system[0].payload["requested_by"] == "SYSTEM:wait-recheck"
    finish_overlap(api)
    cleared = sweeper.sweep_once()
    assert cleared == [{"incident_id": incident_id, "verdict": "CLEARED", "incident_state": "AWAITING_APPROVAL"}]
    assert sweeper.sweep_once() == []  # nothing is waiting any more
    assert events(api, incident_id, AuditEventType.APPROVAL_GRANTED) == []
    assert mutating_after_setup(api) == []
