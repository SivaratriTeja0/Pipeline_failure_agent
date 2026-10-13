"""A finished DRY_RUN is shown as neutral, not as a failure (display only).

A completed dry run ends the incident in ESCALATED by design: nothing was dispatched, so nothing can be verified,
and a person takes it from here. Overview, Reports, Incident Details and Failed Runs used to show that as a red
"needs a human" escalation. Now:

- it is recognised from structured data only (incident state, the plan's execution mode/status/result, audit
  event types and their from/to states), never from message text;
- it is neutral only when the dry run is the sole reason the incident ended: any other escalation, block,
  uncertain execution or recovery failure in the incident keeps it red;
- the incident state and the audit trail are unchanged: reading the views writes nothing.
"""

from datetime import timedelta

import pytest

from core.models.enums import AuditEventType, ExecutionMode, ExecutionStatus, IncidentState
from core.remediation.outcome import ended_by_dry_run_only
from frontend.status_view import split_attention, state_label
from tests.integration.test_guided_fix import RUN, accept, card_of, diagnose, guided_api

E = AuditEventType
S = IncidentState


def dry_run_incident():
    api, cid = guided_api(live=False)
    incident_id = diagnose(api)
    assert accept(api, card_of(api, incident_id)).status_code == 200
    assert api.container.store.get_incident(incident_id).state is S.ESCALATED
    return api, cid, incident_id


def facts(api, incident_id):
    events = list(api.container.audit_store.for_incident(incident_id))
    plans = api.container.store.plans_for_incident(incident_id)
    return events, plans


def extra(events, kind, payload=None, *, remediation_id="rem-other"):
    """A synthetic later event (pure-function tests only; never written to the store)."""
    last = events[-1]
    return last.model_copy(update={"seq": last.seq + 1, "timestamp": last.timestamp + timedelta(seconds=1),
                                   "event_type": kind, "payload": payload or {}, "remediation_id": remediation_id})


def test_a_finished_dry_run_is_recognised_and_every_view_says_so():
    api, cid, incident_id = dry_run_incident()
    events, plans = facts(api, incident_id)
    assert ended_by_dry_run_only(S.ESCALATED, events, plans) is True

    row = next(i for i in api.get("/incidents").json() if i["incident_id"] == incident_id)
    assert row["state"] == "ESCALATED" and row["dry_run_complete"] is True  # the state itself is unchanged
    report = next(r for r in api.get("/reports").json() if r["incident_id"] == incident_id)
    assert report["incident_state"] == "ESCALATED" and report["dry_run_complete"] is True
    assert "dry_run_complete" not in api.get(f"/triage/{incident_id}").json()  # the report schema is unchanged
    run = next(i for i in api.get(f"/airflow-connections/{cid}/failed-runs").json()["items"] if i["dag_run_id"] == RUN)
    assert run["latest_state"] == "ESCALATED" and run["latest_dry_run_complete"] is True
    assert api.get(f"/incidents/{incident_id}/progress").json()["dry_run"] is True


def test_reading_the_views_changes_neither_state_nor_audit_trail():
    api, cid, incident_id = dry_run_incident()
    before = [e.hash for e in api.container.audit_store.all()]
    for path in ("/incidents", "/reports", f"/triage/{incident_id}", f"/incidents/{incident_id}/progress",
                 f"/airflow-connections/{cid}/failed-runs"):
        assert api.get(path).status_code == 200
    assert [e.hash for e in api.container.audit_store.all()] == before
    assert api.container.store.get_incident(incident_id).state is S.ESCALATED


def test_message_text_is_never_used():
    api, _, incident_id = dry_run_incident()
    events, plans = facts(api, incident_id)
    reworded = [e.model_copy(update={"payload": {**e.payload, "reason": "something else entirely"}})
                if e.event_type in (E.INCIDENT_ESCALATED, E.INCIDENT_STATE_CHANGED) else e for e in events]
    assert ended_by_dry_run_only(S.ESCALATED, reworded, plans) is True
    # The dry-run wording on a LIVE plan does not make it a dry run.
    live = [p.model_copy(update={"execution_mode": ExecutionMode.LIVE}) for p in plans]
    assert ended_by_dry_run_only(S.ESCALATED, events, live) is False


def test_a_dry_run_followed_by_another_escalation_reason_stays_red():
    api, _, incident_id = dry_run_incident()
    events, plans = facts(api, incident_id)
    again = [*events, extra(events, E.INCIDENT_ESCALATED, {"reason": "operator escalated"})]
    assert ended_by_dry_run_only(S.ESCALATED, again, plans) is False


@pytest.mark.parametrize("kind, payload", [
    (E.POLICY_BLOCKED, {}),
    (E.REVALIDATION_BLOCKED, {}),
    (E.EXECUTION_BLOCKED, {}),
    (E.EXECUTION_UNCERTAIN, {}),
    (E.EXECUTION_FAILED, {}),
    (E.RECONCILIATION_STARTED, {}),
    (E.VERIFICATION_FAILED, {}),
    (E.VERIFICATION_INCONCLUSIVE, {}),
    (E.EVIDENCE_INTEGRITY_FAILED, {}),
    (E.INCIDENT_STATE_CHANGED, {"from": "VERIFYING", "to": "RE_INVESTIGATING"}),
    (E.INCIDENT_STATE_CHANGED, {"from": "REVALIDATING", "to": "BLOCKED"}),
    (E.INCIDENT_STATE_CHANGED, {"from": "EXECUTING", "to": "EXECUTION_UNCERTAIN"}),
])
def test_any_other_trouble_in_the_incident_keeps_it_red(kind, payload):
    api, _, incident_id = dry_run_incident()
    events, plans = facts(api, incident_id)
    # Earlier in the incident (e.g. a failed LIVE cycle before the mode was switched to DRY_RUN) ...
    earlier = [events[0], events[0].model_copy(update={"event_type": kind, "payload": payload,
                                                        "remediation_id": "rem-other"}), *events[1:]]
    assert ended_by_dry_run_only(S.ESCALATED, earlier, plans) is False
    # ... or after it.
    assert ended_by_dry_run_only(S.ESCALATED, [*events, extra(events, kind, payload)], plans) is False


def test_only_an_escalated_incident_whose_latest_plan_was_a_dry_run_qualifies():
    api, _, incident_id = dry_run_incident()
    events, plans = facts(api, incident_id)
    for state in (S.BLOCKED, S.RESOLVED, S.EXECUTION_UNCERTAIN, S.AWAITING_APPROVAL):
        assert ended_by_dry_run_only(state, events, plans) is False
    assert ended_by_dry_run_only(S.ESCALATED, events, []) is False
    for update in ({"execution_status": ExecutionStatus.UNCERTAIN}, {"execution_status": ExecutionStatus.FAILED},
                   {"execution_result": {"mode": "DRY_RUN", "dispatched": True}}, {"execution_result": None},
                   {"action_execution_id": None}):
        assert ended_by_dry_run_only(S.ESCALATED, events, [p.model_copy(update=update) for p in plans]) is False
    no_dry_run_event = [e for e in events if e.event_type is not E.EXECUTION_DRY_RUN]
    assert ended_by_dry_run_only(S.ESCALATED, no_dry_run_event, plans) is False


def test_overview_counts_a_dry_run_separately_and_keeps_real_escalations_red():
    incidents = [{"incident_id": "a", "state": "ESCALATED", "dry_run_complete": True},
                 {"incident_id": "b", "state": "ESCALATED", "dry_run_complete": False},
                 {"incident_id": "c", "state": "BLOCKED"},
                 {"incident_id": "d", "state": "EXECUTION_UNCERTAIN", "dry_run_complete": True},  # never neutral
                 {"incident_id": "e", "state": "RESOLVED"}]
    urgent, dry_runs = split_attention(incidents)
    assert [i["incident_id"] for i in urgent] == ["b", "c", "d"]
    assert [i["incident_id"] for i in dry_runs] == ["a"]
    assert state_label("ESCALATED", True) == ("Dry run: nothing sent (ESCALATED)", "blue")
    assert state_label("RESOLVED", True) == ("Dry run: nothing sent (closed by a person)", "blue")
    assert state_label("ESCALATED", False) == ("ESCALATED", "red")
    assert state_label("BLOCKED", True) == ("BLOCKED", "red")
