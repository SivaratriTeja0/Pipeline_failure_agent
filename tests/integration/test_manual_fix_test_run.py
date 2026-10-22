"""Phase 8, Y3: manual fixes are confirmed only by a later successful run, which the engineer triggers.

- every GUIDED_MANUAL card ends with the explicit test-run step (and the next scheduled run, when Airflow says);
- Re-check says exactly what it looked for and what it found; with no newer run it changes nothing;
- Re-check with a later successful run proposes a rerun plan that still needs its own approval;
- no state wording implies success before verification;
- the optional RECHECK_AUTO_MINUTES sweeper only re-checks (read-only), within a bounded window.
"""

import re

import pytest

from api.auto_recheck import AutoRechecker, auto_recheck_settings
from core.models.enums import AuditEventType, IncidentState, LLMMode
from core.models.guided import DraftClaim, FixType, SolutionDraft
from core.models.report import UniversalTriageReport
from core.remediation.fix_confirmation import FixVerdict, assess_fix
from core.remediation.progress import WAITING_FOR_SUCCESSFUL_RUN, build_progress
from core.remediation.solution_card import MAX_STEPS, TEST_RUN_STEP, build_solution_card
from core.config import ExecutionMode
from core.taxonomy.categories import FailureCategory
from demo.fake_airflow.state import simulate_test_run
from tests.integration.test_guided_fix import mutating_after_setup, AUTH_ERROR, TYPE_ERROR, card_of, concluded, diagnose, guided_api, set_error

FIX_NOTE = {"note": "guarded None amounts"}


def code_bug_incident():
    api, _ = guided_api(provider=concluded("CODE_LOGIC_BUG", "unhandled_case"))
    set_error(api, TYPE_ERROR)
    return api, diagnose(api)


def audit_kinds(api, incident_id):
    return [e for e in api.container.audit_store.for_incident(incident_id)]


# ----------------------------------------------------------------------------- the card


@pytest.mark.parametrize("scenario, category, subcategory, error, next_run", [
    ("hero_transient_network", "CODE_LOGIC_BUG", "unhandled_case", TYPE_ERROR, None),
    ("hero_transient_network", "SECURITY_AUTHORIZATION", "expired_credential", AUTH_ERROR, None),
    ("schema_drift", "SOURCE_SCHEMA_DRIFT", "column_missing", None, "2026-10-10 00:00 UTC"),
])
def test_every_manual_fix_card_ends_with_the_test_run_step(scenario, category, subcategory, error, next_run):
    api, _ = guided_api(provider=concluded(category, subcategory), scenario=scenario)
    if error:
        set_error(api, error)
    card = card_of(api, diagnose(api))["card"]
    assert card["fix_type"] == "GUIDED_MANUAL"
    last = card["steps"][-1]["text"]
    assert last.startswith(TEST_RUN_STEP)
    assert "this agent cannot trigger runs" in last and last.count("Re-check") >= 1
    if next_run:
        assert last.endswith(f"Or wait until the next scheduled run at {next_run}, then click Re-check.")
    else:
        assert last == TEST_RUN_STEP


def test_the_test_run_step_survives_a_long_ai_step_list_and_cites_evidence():
    api, incident_id = code_bug_incident()
    # the steps stand for a real model's prose (Phase 2.3: scripted MOCK steps are never shown)
    report = UniversalTriageReport.model_validate(api.get(f"/triage/{incident_id}").json()).model_copy(
        update={"llm_mode": LLMMode.LIVE})
    log_id = next(e.evidence_id for e in report.evidence if e.category.value in ("LOG", "STACK_TRACE"))
    draft = SolutionDraft(headline="h", plain_cause=DraftClaim(text="cause", evidence_ids=[log_id]),
                          steps=[DraftClaim(text=f"AI step {n}", evidence_ids=[log_id]) for n in range(MAX_STEPS)])
    card = build_solution_card(report=report, plan=None, draft=draft, injection_suspected=False,
                               execution_mode=ExecutionMode.DRY_RUN, now=report.created_at).card
    assert card.fix_type is FixType.GUIDED_MANUAL and len(card.steps) == MAX_STEPS
    assert card.steps[-1].text == TEST_RUN_STEP and card.steps[-1].evidence_ids


# ----------------------------------------------------------------------------- Re-check


def test_recheck_with_no_newer_run_says_so_and_changes_nothing():
    api, incident_id = code_bug_incident()
    first = api.post(f"/incidents/{incident_id}/fix-applied", who="human-engineer", json=FIX_NOTE).json()
    again = api.post(f"/incidents/{incident_id}/recheck", who="human-engineer").json()
    for response in (first, again):
        check = response["check"]
        assert check["verdict"] == "UNCONFIRMED"
        assert check["looked_for"].startswith("A run of load in this DAG that started after the failure")
        assert re.fullmatch(r"No run of load newer than the failure \(.+\) yet\.", check["found"]), check["found"]
        assert check["summary"].startswith("Not confirmed yet: No run of load newer than the failure")
        assert response["incident_state"] == "AWAITING_FIX_CONFIRMATION" and response["plan_id"] is None
    assert api.get(f"/incidents/{incident_id}/remediation").json()["plans"] == []
    assert mutating_after_setup(api) == []
    rechecks = [e for e in audit_kinds(api, incident_id) if e.event_type is AuditEventType.RECHECK_COMPLETED]
    assert len(rechecks) == 2 and all(e.payload["found"].startswith("No run of load") for e in rechecks)
    progress = api.get(f"/incidents/{incident_id}/progress").json()
    assert progress["outcome"]["title"] == WAITING_FOR_SUCCESSFUL_RUN and progress["healthy"] is False
    assert "this agent cannot trigger runs" in progress["outcome"]["what_you_can_do"]
    accepted = next(s for s in progress["stages"] if s["key"] == "accepted")
    assert accepted["detail"].endswith("waiting for a successful run")


def test_recheck_with_a_later_successful_run_proposes_a_rerun_that_still_needs_approval():
    api, incident_id = code_bug_incident()
    api.post(f"/incidents/{incident_id}/fix-applied", who="human-engineer", json=FIX_NOTE)
    simulate_test_run(api.state, "sales_etl", "load", succeeded=True, at=api.clock().isoformat())
    api.clock.advance(60)
    response = api.post(f"/incidents/{incident_id}/recheck", who="human-engineer").json()
    check = response["check"]
    assert check["verdict"] == "CONFIRMED" and check["found"].startswith("1 later run(s) of load succeeded")
    assert response["incident_state"] == "AWAITING_APPROVAL" and response["plan_id"]
    plan = api.get(f"/remediation/{response['plan_id']}").json()["plan"]
    assert plan["approval_status"] == "PENDING" and plan["execution_status"] == "NOT_EXECUTED"
    assert plan["executed"] is False and mutating_after_setup(api) == []


def test_a_successful_run_from_before_the_failure_is_not_proof():
    from datetime import datetime, timezone

    failure = datetime(2026, 10, 9, 0, 4, tzinfo=timezone.utc)
    check = assess_fix(category=FailureCategory.CODE_LOGIC_BUG, task_id="load", original_signals=set(), fresh=[],
                       failure_time=failure, run_still_failed=True)
    assert check.verdict is FixVerdict.UNCONFIRMED
    assert check.found == "No run of load newer than the failure (2026-10-09T00:04+00:00) yet."


# ----------------------------------------------------------------------------- wording

SUCCESS_WORDS = re.compile(r"(?i)\b(healthy|fixed|resolved|recovered|succeeded|success|worked|confirmed)\b")
NOT_YET_VERIFIED = [s for s in IncidentState if s not in (IncidentState.RESOLVED, IncidentState.NO_ACTION_REQUIRED)]


@pytest.mark.parametrize("state", NOT_YET_VERIFIED, ids=lambda s: s.value)
def test_no_state_wording_implies_success_before_verification(state):
    progress = build_progress("inc-x", state, [], None)
    assert progress.healthy is False
    for text in (progress.outcome.title, progress.outcome.what_happened):
        assert not SUCCESS_WORDS.search(text), (state.value, text)
    assert not any(s.status.value == "done" and s.key == "healthy" for s in progress.stages)


@pytest.mark.parametrize("verdict_case", ["unconfirmed", "refuted"])
def test_unconfirmed_and_refuted_rechecks_never_claim_the_fix_worked(verdict_case):
    api, _ = guided_api(provider=concluded("SOURCE_SCHEMA_DRIFT", "column_missing"), scenario="schema_drift")
    incident_id = diagnose(api)
    response = api.post(f"/incidents/{incident_id}/fix-applied", who="human-engineer", json=FIX_NOTE).json()
    if verdict_case == "refuted":  # the same recognised error comes back in the test run
        simulate_test_run(api.state, "sales_etl", "load", succeeded=False, at=api.clock().isoformat(),
                          log="ERROR - AnalysisException: Column 'amount_usd' not found in source crm.orders\n")
        api.clock.advance(60)
        response = api.post(f"/incidents/{incident_id}/recheck", who="human-engineer").json()
    check = response["check"]
    assert check["verdict"] == verdict_case.upper()
    assert not re.search(r"(?i)\bconfirmed from airflow\b|\bis fixed\b|\bhealthy\b", check["summary"])


# ----------------------------------------------------------------------------- optional auto re-check


@pytest.mark.parametrize("env, expected", [
    ({}, None), ({"RECHECK_AUTO_MINUTES": "0"}, None), ({"RECHECK_AUTO_MINUTES": "abc"}, None),
    ({"RECHECK_AUTO_MINUTES": "10"}, (10.0, 1440.0)),
    ({"RECHECK_AUTO_MINUTES": "5", "RECHECK_AUTO_FOR_MINUTES": "60"}, (5.0, 60.0)),
    ({"RECHECK_AUTO_MINUTES": "5", "RECHECK_AUTO_FOR_MINUTES": "-1"}, None),
])
def test_auto_recheck_is_off_by_default_and_fails_closed_on_bad_settings(env, expected):
    assert auto_recheck_settings(env) == expected


def test_auto_recheck_only_reads_within_its_window_and_never_executes():
    api, incident_id = code_bug_incident()
    api.post(f"/incidents/{incident_id}/fix-applied", who="human-engineer", json=FIX_NOTE)
    sweeper = AutoRechecker(api.container, interval_minutes=10, window_minutes=60)

    first = sweeper.sweep_once()
    assert first == [{"incident_id": incident_id, "verdict": "UNCONFIRMED",
                      "incident_state": "AWAITING_FIX_CONFIRMATION"}]
    system = [e for e in audit_kinds(api, incident_id)
              if e.event_type is AuditEventType.RECHECK_COMPLETED and e.actor == "SYSTEM"]
    assert len(system) == 1 and system[0].payload["requested_by"] == "SYSTEM:auto-recheck"

    simulate_test_run(api.state, "sales_etl", "load", succeeded=True, at=api.clock().isoformat())
    api.clock.advance(60)
    confirmed = sweeper.sweep_once()
    assert confirmed[0]["verdict"] == "CONFIRMED" and confirmed[0]["incident_state"] == "AWAITING_APPROVAL"
    plans = api.get(f"/incidents/{incident_id}/remediation").json()["plans"]
    assert len(plans) == 1 and plans[0]["plan"]["approval_status"] == "PENDING"
    assert mutating_after_setup(api) == []
    assert not any(e.event_type is AuditEventType.APPROVAL_GRANTED for e in audit_kinds(api, incident_id))
    assert sweeper.sweep_once() == []  # nothing is awaiting confirmation any more


def test_auto_recheck_stops_after_the_window():
    api, incident_id = code_bug_incident()
    api.post(f"/incidents/{incident_id}/fix-applied", who="human-engineer", json=FIX_NOTE)
    api.clock.advance(61 * 60)
    outcome = AutoRechecker(api.container, interval_minutes=10, window_minutes=60).sweep_once()
    assert outcome == [{"incident_id": incident_id, "skipped": "outside the auto re-check window"}]
    rechecks = [e for e in audit_kinds(api, incident_id) if e.event_type is AuditEventType.RECHECK_COMPLETED]
    assert [e.actor for e in rechecks] == ["HUMAN:human-engineer"]  # only the one from fix-applied
