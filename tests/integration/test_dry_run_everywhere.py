"""One decision, every surface: "this incident ended only because a DRY_RUN finished".

core/remediation/outcome.py::ended_by_dry_run_only is the single function every surface uses: Overview (via
/incidents), Reports, the progress tracker, Failed Runs, the similar-incidents table, notifications and the
evaluation counts. These tests render each surface for the same incident and check they agree, and check:

- notifications: a dry run alone sends no "Incident escalated" alert on any channel (the suppression is logged);
  the "Execution DRY_RUN" result message is still sent, saying nothing was sent to Airflow; if anything else
  went wrong in the incident, before or after the dry run, the escalation alert is still sent;
- the similar-incidents table shows "Dry run: nothing sent" and never shows a dry run as resolved, including
  after a person closes it;
- state and audit trail are unchanged by any of this.
"""

import copy
import logging

import httpx
import pytest

from actions.executor.executor import ExecutionReport
from api.orchestrator import HealingOutcome
from core.models.enums import AuditEventType, IncidentState
from core.remediation.outcome import ended_by_dry_run_only
from evaluation.evaluator import Observation, metrics
from frontend.status_view import DRY_RUN_LABEL, resolved_count, split_attention, state_label
from notifications.notifier import EmailNotifier, NotificationKind, SlackNotifier
from tests.integration.test_guided_fix import RUN, accept, card_of, diagnose, guided_api

E = AuditEventType
S = IncidentState
SECOND_RUN = "scheduled__2026-10-09T00:00:00+00:00"
NOTHING_SENT = "nothing was sent to Airflow; a person decides next steps"


class Channels:
    """Console (built in), Slack (mock HTTP) and email (fake SMTP) all attached to the API's notifier."""

    def __init__(self, api, monkeypatch):
        self.console = api.console
        self.slack: list[str] = []
        self.email: list[str] = []
        http = httpx.Client(transport=httpx.MockTransport(
            lambda request: self.slack.append(request.content.decode()) or httpx.Response(200)))
        outer = self

        class FakeSMTP:
            def __init__(self, *args, **kwargs):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def send_message(self, message):
                outer.email.append(str(message["Subject"]))

        monkeypatch.setattr("notifications.notifier.smtplib.SMTP", FakeSMTP)
        api.container.notifier.notifiers += [SlackNotifier("https://hooks.slack.example/T/B/X", http),
                                             EmailNotifier("smtp.example", 25, "triage@example", ["oncall@example"])]

    def kinds(self, incident_id):
        return [n.kind for n in self.console.sent if n.incident_id == incident_id]

    def escalation_everywhere(self, incident_id) -> tuple[bool, bool, bool]:
        return (NotificationKind.ESCALATION in self.kinds(incident_id),
                any("[ESCALATION]" in text and incident_id in text for text in self.slack),
                any(subject == "[pipeline-triage] Incident escalated" for subject in self.email))


def dry_run(monkeypatch, *, before=None):
    api, cid = guided_api(live=False)
    channels = Channels(api, monkeypatch)
    incident_id = diagnose(api)
    if before is not None:
        before(api, incident_id)
    assert accept(api, card_of(api, incident_id)).status_code == 200
    return api, cid, channels, incident_id


def second_failed_run(api) -> str:
    """A copy of the failed run under another run id, so a second incident can list the first as similar."""
    state = api.state
    for name in ("dag_runs", "task_instances", "logs"):
        rows = getattr(state, name)
        rows += [{**copy.deepcopy(r), "dag_run_id": SECOND_RUN} for r in rows if r.get("dag_run_id") == RUN]
    r = api.post("/triage", json={"pipeline_id": "sales_etl", "airflow_ref": {"dag_run_id": SECOND_RUN,
                                                                               "task_id": "load"}})
    assert r.status_code == 201, r.text
    return r.json()["incident_id"]


def surfaces(api, cid, incident_id) -> dict[str, tuple[str, str]]:
    """The label and tone each surface shows for ``incident_id``."""
    row = next(i for i in api.get("/incidents").json() if i["incident_id"] == incident_id)
    report = next(r for r in api.get("/reports").json() if r["incident_id"] == incident_id)
    progress = api.get(f"/incidents/{incident_id}/progress").json()
    run = next(i for i in api.get(f"/airflow-connections/{cid}/failed-runs").json()["items"] if i["dag_run_id"] == RUN)
    other = second_failed_run(api) if not hasattr(api, "_second") else api._second
    api._second = other
    similar = next(s for s in api.get(f"/incidents/{other}/similar").json()["similar"]
                   if s["incident_id"] == incident_id)
    return {"overview": state_label(row["state"], row["dry_run_complete"]),
            "reports": state_label(report["incident_state"], report["dry_run_complete"]),
            "tracker": state_label(progress["incident_state"], progress["dry_run"]),
            "failed_runs": state_label(run["latest_state"], run["latest_dry_run_complete"]),
            "similar": state_label(similar["incident_state"], similar["dry_run_complete"])}


def evaluation_counts(api, incident_id) -> dict:
    record = api.container.store.get_incident(incident_id)
    obs = Observation(sid="X", part_r="1", title="x", llm_mode="MOCK", expected_category="NETWORK_CONNECTIVITY",
                      expected_remediation_class="AUTOMATABLE", expected_final_state="RESOLVED", expected_clears=0,
                      final_state=record.state.value,
                      dry_run_end=ended_by_dry_run_only(record.state, api.container.audit_store.for_incident(
                          incident_id), api.container.store.plans_for_incident(incident_id)))
    return metrics([obs])


def test_every_surface_agrees_on_a_dry_run_alone(monkeypatch):
    api, cid, channels, incident_id = dry_run(monkeypatch)
    audit_before = [e.hash for e in api.container.audit_store.all()]

    shown = surfaces(api, cid, incident_id)
    assert set(shown.values()) == {(f"{DRY_RUN_LABEL} (ESCALATED)", "blue")}, shown
    incidents = api.get("/incidents").json()
    urgent, dry_runs = split_attention(incidents)
    assert incident_id in [i["incident_id"] for i in dry_runs] and incident_id not in [i["incident_id"] for i in urgent]
    assert channels.escalation_everywhere(incident_id) == (False, False, False)
    result = [n for n in channels.console.sent if n.kind is NotificationKind.EXECUTION_RESULT
              and n.incident_id == incident_id]
    assert len(result) == 1 and NOTHING_SENT in result[0].title
    assert any(NOTHING_SENT in text for text in channels.slack)
    assert any(NOTHING_SENT in subject for subject in channels.email)
    counts = evaluation_counts(api, incident_id)
    assert counts["healing"]["dry_run_ends"] == 1 and counts["investigation"]["false_escalation_rate"] == 0

    # State unchanged (still ESCALATED); reading the surfaces wrote no audit event of its own.
    assert api.container.store.get_incident(incident_id).state is S.ESCALATED
    own = [e for e in api.container.audit_store.all() if e.incident_id == incident_id]
    assert [e.hash for e in api.container.audit_store.all() if e.hash in audit_before] == audit_before
    assert all(e.event_type is not E.INCIDENT_RESOLVED for e in own)


def test_the_suppression_is_logged(monkeypatch, caplog):
    with caplog.at_level(logging.INFO):
        _, _, _, incident_id = dry_run(monkeypatch)
    suppressed = [r for r in caplog.records if r.getMessage() == "escalation_alert_suppressed"]
    assert suppressed and getattr(suppressed[0], "incident_id", None) == incident_id
    assert getattr(suppressed[0], "reason", None) == "dry_run_only"


def test_a_dry_run_followed_by_another_escalation_reason_still_alerts_on_every_channel(monkeypatch):
    api, cid, channels, incident_id = dry_run(monkeypatch)
    assert channels.escalation_everywhere(incident_id) == (False, False, False)
    orch = api.container.orchestrator_for_incident(incident_id)
    plan = max(api.container.store.plans_for_incident(incident_id), key=lambda p: p.plan_version)
    orch._life.record(incident_id, E.INCIDENT_ESCALATED, {"reason": "operator escalated"},
                      remediation_id="rem-other")
    orch._notify_outcome(HealingOutcome(execution=ExecutionReport(remediation_id=plan.remediation_id,
                                                                  outcome="DRY_RUN", plan=plan, detail="x"),
                                        incident_state=S.ESCALATED))
    assert channels.escalation_everywhere(incident_id) == (True, True, True)
    shown = surfaces(api, cid, incident_id)
    assert set(shown.values()) == {("ESCALATED", "red")}, shown
    assert evaluation_counts(api, incident_id)["healing"]["dry_run_ends"] == 0


@pytest.mark.parametrize("kind", [E.EXECUTION_FAILED, E.VERIFICATION_FAILED, E.EXECUTION_UNCERTAIN,
                                  E.POLICY_BLOCKED])
def test_earlier_trouble_in_the_incident_still_alerts_on_every_channel(monkeypatch, kind):
    def trouble(api, incident_id):
        api.container.orchestrator_for_incident(incident_id)._life.record(incident_id, kind, {},
                                                                          remediation_id="rem-earlier")

    api, cid, channels, incident_id = dry_run(monkeypatch, before=trouble)
    assert channels.escalation_everywhere(incident_id) == (True, True, True)
    assert set(surfaces(api, cid, incident_id).values()) == {("ESCALATED", "red")}


def test_a_closed_dry_run_never_shows_as_resolved_or_a_successful_fix(monkeypatch):
    api, cid, _, incident_id = dry_run(monkeypatch)
    closed = api.post(f"/incidents/{incident_id}/manual-close", who="alice", json={"note": "rerun by hand"})
    assert closed.status_code == 200 and api.container.store.get_incident(incident_id).state is S.RESOLVED

    shown = surfaces(api, cid, incident_id)
    assert set(shown.values()) == {(f"{DRY_RUN_LABEL} (closed by a person)", "blue")}, shown
    assert all("RESOLVED" not in text for text, _ in shown.values())
    incidents = api.get("/incidents").json()
    assert resolved_count(incidents) == 0
    progress = api.get(f"/incidents/{incident_id}/progress").json()
    assert progress["healthy"] is False and "resolved" not in progress["outcome"]["title"].lower()
    similar = next(s for s in api.get(f"/incidents/{api._second}/similar").json()["similar"]
                   if s["incident_id"] == incident_id)
    assert similar["dry_run_complete"] is True and similar["verified_fix"] is False
