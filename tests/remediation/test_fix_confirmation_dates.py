"""SPEC L10 / I19 (B-02): a later run confirms a manual fix only if its date is on or after the failed run's.

Named tests required by I19 (fix-confirmation part):
- a backfill of an older interval does not confirm a fix;
- a later run with an unreadable date does not count;
- dates are compared like with like (logical_date with logical_date, run_after with run_after);
- a fix confirmed by a later run never yields HIGH remediation confidence, and its plan always carries the
  "confirms the fix, not the original interval" condition (code-worded, deterministic, must be acknowledged).

The comparison is checked against REAL scheduled, manual, old-date manual and backfill run objects recorded from
local Airflow 2.10.5 and 3.3.2 (tests/contract/fixtures/airflow_*_run_types/), and end to end against FAKE AIRFLOW.
"""

import json
from datetime import datetime
from pathlib import Path

import pytest

from adapters.airflow.schemas import AirflowDagRun
from core.evidence.conventions import BASIS_DIRECT, CAUSE_CLEARED_BASIS, LATER_TASK_RUNS
from core.models.enums import ConfidenceLevel, EvidenceCategory, Reliability, RerunSafety
from core.reasoning.remediation_confidence import compute_remediation_confidence
from core.remediation.fix_confirmation import (
    FIX_CONFIRMED_CONDITION_ID,
    RunDates,
    compare_run_dates,
    fix_confirmation_condition,
)
from demo.fake_airflow.state import simulate_test_run
from tests.factories import evidence
from tests.integration.test_guided_fix import (TYPE_ERROR, concluded, diagnose, guided_api, mutating_after_setup,
                                              set_error)

FIXTURES = Path(__file__).resolve().parents[1] / "contract" / "fixtures"
FIX_NOTE = {"note": "guarded None amounts"}
FAILED_LOGICAL = "2026-10-08T00:00:00+00:00"  # the hero fixture's failed run (scheduled__2026-10-08...)


def dt(text: str) -> datetime:
    return datetime.fromisoformat(text)


def dates(run_id: str, *, logical: str | None, run_after: str | None = None, run_type: str = "manual") -> RunDates:
    return RunDates(dag_run_id=run_id, run_type=run_type, logical_date=dt(logical) if logical else None,
                    run_after=dt(run_after) if run_after else None)


FAILED = dates("scheduled__f", logical="2026-10-12T00:00:00+00:00", run_after="2026-10-12T00:00:00+00:00",
               run_type="scheduled")


# ---------------------------------------------------------------- the rule (core, platform-neutral)


def test_a_later_interval_counts_and_names_the_date_source():
    c = compare_run_dates(FAILED, dates("manual__x", logical="2026-10-13T09:00:00+00:00"))
    assert c.counts and c.date_source == "logical_date" and c.later_date == dt("2026-10-13T09:00:00+00:00")
    assert c.failed_date == dt("2026-10-12T00:00:00+00:00")


def test_the_same_interval_counts():
    assert compare_run_dates(FAILED, dates("manual__x", logical="2026-10-12T00:00:00+00:00")).counts


def test_a_backfill_of_an_older_interval_does_not_confirm_a_fix():
    c = compare_run_dates(FAILED, dates("backfill__x", logical="2026-09-15T00:00:00+00:00", run_type="backfill"))
    assert not c.counts and "older interval" in c.reason and "backfill" in c.reason


def test_a_manual_run_with_a_wrong_older_date_does_not_count():
    c = compare_run_dates(FAILED, dates("manual__old", logical="2026-09-01T00:00:00+00:00"))
    assert not c.counts and "older interval" in c.reason


@pytest.mark.parametrize("failed, later", [
    (dates("f", logical=None), dates("l", logical=None)),
    (dates("f", logical="2026-10-12T00:00:00+00:00"), dates("l", logical=None)),  # 2.x failed, no run_after
    (dates("f", logical=None, run_after="2026-10-12T00:00:00+00:00"), dates("l", logical="2026-10-13T00:00:00+00:00")),
    (None, dates("l", logical="2026-10-13T00:00:00+00:00")),
    (FAILED, None),
])
def test_a_later_run_with_an_unreadable_date_does_not_count(failed, later):
    c = compare_run_dates(failed, later)
    assert not c.counts and c.date_source is None and "unreadable" in c.reason


def test_dates_are_compared_like_with_like_never_mixed():
    # logical dates exist on both: they decide, even though the later run_after is newer than the failed one
    older_logical = dates("l", logical="2026-09-01T00:00:00+00:00", run_after="2026-10-13T00:00:00+00:00")
    c = compare_run_dates(FAILED, older_logical)
    assert not c.counts and c.date_source == "logical_date"
    # no logical date on the later run (an Airflow 3 manual run): run_after is compared with run_after
    manual3 = dates("manual__3", logical=None, run_after="2026-10-13T09:00:00+00:00")
    c = compare_run_dates(FAILED, manual3)
    assert c.counts and c.date_source == "run_after" and c.failed_date == FAILED.run_after
    # never the later run's run_after against the failed run's logical date
    failed_logical_only = dates("f", logical="2026-10-12T00:00:00+00:00")
    assert not compare_run_dates(failed_logical_only, manual3).counts


# ---------------------------------------------------------------- real recorded runs (2.10.5 and 3.3.2)


def recorded(version: str) -> tuple[dict, list[AirflowDagRun]]:
    folder = FIXTURES / f"airflow_{version.replace('.', '_')}_run_types"
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    runs = [AirflowDagRun.model_validate(json.loads((folder / name).read_text(encoding="utf-8")))
            for name in manifest["files"] if name.startswith("dag_run_")]
    return manifest, runs


def as_dates(run: AirflowDagRun) -> RunDates:
    return RunDates(dag_run_id=run.dag_run_id, run_type=run.run_type, logical_date=run.logical_date,
                    run_after=run.run_after)


@pytest.mark.parametrize("version", ["2.10.5", "3.3.2"])
def test_recorded_run_objects_are_real_and_cover_every_run_type(version):
    manifest, runs = recorded(version)
    assert manifest["provenance"].startswith(f"RECORDED FROM A LIVE AIRFLOW {version}")
    assert {r.run_type for r in runs} >= {"scheduled", "manual", "backfill"}
    assert sum(r.run_type == "scheduled" for r in runs) >= 2 and sum(r.run_type == "manual" for r in runs) >= 2


@pytest.mark.parametrize("version", ["2.10.5", "3.3.2"])
def test_recorded_runs_against_the_first_scheduled_run(version):
    manifest, runs = recorded(version)
    scheduled = sorted((r for r in runs if r.run_type == "scheduled"), key=lambda r: r.logical_date)
    failed, next_interval = as_dates(scheduled[0]), as_dates(scheduled[1])
    old_manual = dt(manifest["old_manual_logical_date"])
    backfill = next(as_dates(r) for r in runs if r.run_type == "backfill")
    manual_old = next(as_dates(r) for r in runs if r.run_type == "manual" and r.logical_date == old_manual)
    manual_now = next(as_dates(r) for r in runs if r.run_type == "manual" and r.logical_date != old_manual)

    assert compare_run_dates(failed, next_interval).counts  # the next scheduled interval
    assert not compare_run_dates(failed, backfill).counts  # a backfill of an older interval
    assert not compare_run_dates(failed, manual_old).counts  # a manual run with a wrong (older) date
    now = compare_run_dates(failed, manual_now)  # a manual test run triggered after the fix
    assert now.counts
    # Airflow 3 manual runs carry no logical date: then, and only then, run_after is compared with run_after
    expected_source = "run_after" if manual_now.logical_date is None else "logical_date"
    assert now.date_source == expected_source


# ---------------------------------------------------------------- condition and cap


CONFIRMING = {"dag_run_id": "manual__2026-10-09T01:00:00+00:00", "run_type": "manual", "date_source": "logical_date",
              "date": "2026-10-09T01:00:00+00:00", "failed_date": FAILED_LOGICAL}


def test_the_fix_condition_is_generated_deterministically():
    first, again = fix_confirmation_condition(CONFIRMING), fix_confirmation_condition(dict(CONFIRMING))
    assert first == again and first.condition_id == FIX_CONFIRMED_CONDITION_ID
    assert first.source_rule == "L10.fix_confirmation" and first.machine_check is None
    assert first.text == (
        "The later run manual__2026-10-09T01:00:00+00:00 (manual, logical_date 2026-10-09T01:00:00+00:00) confirms "
        "the fix, not the original interval (logical_date 2026-10-08T00:00:00+00:00); re-running the failed run "
        "processes that interval again.")


def test_a_later_run_item_never_counts_as_high_even_if_marked_high_and_direct():
    item = evidence("later", category=EvidenceCategory.RUN_HISTORY, reliability=Reliability.HIGH,
                    metadata={CAUSE_CLEARED_BASIS: BASIS_DIRECT, LATER_TASK_RUNS: {"successes": 1, "failures": [],
                                                                                   "confirming_run": CONFIRMING}})
    result = compute_remediation_confidence(
        diagnostic_confidence=ConfidenceLevel.HIGH, rerun_safety=RerunSafety.SAFE, cause_cleared_items=[item],
        same_action_previously_failed=False, cause_cleared_test_capability_unavailable=False)
    assert result.level is ConfidenceLevel.MEDIUM
    assert any(b.name == "later_run_capped" and not b.passed for b in result.basis)


# ---------------------------------------------------------------- end to end (FAKE AIRFLOW)


def code_bug_incident():
    api, _ = guided_api(provider=concluded("CODE_LOGIC_BUG", "unhandled_case"))
    set_error(api, TYPE_ERROR)
    incident_id = diagnose(api)
    api.post(f"/incidents/{incident_id}/fix-applied", who="human-engineer", json=FIX_NOTE)
    return api, incident_id


def recheck(api, incident_id):
    api.clock.advance(60)
    return api.post(f"/incidents/{incident_id}/recheck", who="human-engineer").json()


def later_run(api, **kw) -> str:
    at = api.clock().isoformat()
    return simulate_test_run(api.state, "sales_etl", "load", succeeded=True, at=at, **kw)


@pytest.mark.parametrize("label, kw", [
    ("manual test run", {}),
    ("next scheduled interval", {"run_type": "scheduled", "logical_date": "2026-10-09T00:00:00+00:00",
                                 "run_id": "scheduled__2026-10-09T00:00:00+00:00"}),
])
def test_manual_run_and_next_scheduled_interval_confirm_with_the_condition(label, kw):
    api, incident_id = code_bug_incident()
    run_id = later_run(api, **kw)
    response = recheck(api, incident_id)
    check = response["check"]
    assert check["verdict"] == "CONFIRMED", (label, check)
    assert run_id in check["summary"] and "not the original interval" in check["summary"]
    plan = api.get(f"/remediation/{response['plan_id']}").json()["plan"]
    cond = next(c for c in plan["conditions"] if c["condition_id"] == FIX_CONFIRMED_CONDITION_ID)
    run_type = kw.get("run_type", "manual")
    assert cond["text"].startswith(f"The later run {run_id} ({run_type}, logical_date ")
    assert f"not the original interval (logical_date {FAILED_LOGICAL})" in cond["text"]
    assert plan["remediation_confidence"] != "HIGH"
    later_item = next(e for e in api.get(f"/triage/{incident_id}").json()["evidence"]
                      if LATER_TASK_RUNS in e["metadata"] and e["metadata"][LATER_TASK_RUNS].get("confirming_run"))
    assert later_item["reliability"] == "MEDIUM" and later_item["metadata"][CAUSE_CLEARED_BASIS] == BASIS_DIRECT


@pytest.mark.parametrize("label, kw, reason", [
    ("backfill of an older interval", {"run_type": "backfill", "logical_date": "2026-09-15T00:00:00+00:00",
                                       "run_id": "backfill__2026-09-15T00:00:00+00:00"}, "older interval"),
    ("manual run with a wrong older date", {"logical_date": "2026-09-01T00:00:00+00:00",
                                            "run_id": "manual__2026-09-01T00:00:00+00:00"}, "older interval"),
    ("unreadable date", {"logical_date": None, "run_id": "manual__nodate"}, "unreadable"),
])
def test_older_and_unreadable_runs_do_not_confirm_and_the_recheck_says_why(label, kw, reason):
    api, incident_id = code_bug_incident()
    run_id = later_run(api, **kw)
    response = recheck(api, incident_id)
    check = response["check"]
    assert check["verdict"] == "UNCONFIRMED", (label, check)
    assert response["plan_id"] is None and response["incident_state"] == "AWAITING_FIX_CONFIRMATION"
    said = " ".join([check["found"], *check["still_unknown"]])
    assert run_id in said and reason in said, said
    assert api.get(f"/incidents/{incident_id}/remediation").json()["plans"] == []
    assert mutating_after_setup(api) == []


def test_the_fix_condition_must_be_acknowledged_and_llm_wording_cannot_change_it():
    api, incident_id = code_bug_incident()
    later_run(api)
    response = recheck(api, incident_id)
    view = api.get(f"/remediation/{response['plan_id']}").json()
    plan = view["plan"]
    ids = [c["condition_id"] for c in plan["conditions"]]
    assert FIX_CONFIRMED_CONDITION_ID in ids
    body = {"plan_version": plan["plan_version"], "displayed_plan_hash": view["server_plan_hash"],
            "conditions_acknowledged": [i for i in ids if i != FIX_CONFIRMED_CONDITION_ID]}
    refused = api.post(f"/remediation/{plan['remediation_id']}/approve", who="alice", json=body)
    assert refused.status_code in (400, 409, 422) and FIX_CONFIRMED_CONDITION_ID in refused.text
    body["conditions_acknowledged"] = ids
    assert api.post(f"/remediation/{plan['remediation_id']}/approve", who="alice", json=body).status_code == 200
    from core.remediation.plan_builder import _LLM_WORDABLE
    assert not _LLM_WORDABLE.match("L10.fix_confirmation")


def test_condition_dates_match_the_recorded_shape():
    """The condition shows the date source; for a run_after comparison it says run_after on both sides."""
    cond = fix_confirmation_condition({**CONFIRMING, "date_source": "run_after"})
    assert "(manual, run_after 2026-10-09T01:00:00+00:00)" in cond.text
    assert "original interval (run_after 2026-10-08T00:00:00+00:00)" in cond.text
