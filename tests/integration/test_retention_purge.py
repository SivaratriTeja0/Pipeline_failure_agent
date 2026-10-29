"""SPEC Part X, retention (I28): python -m api.cli purge --dry-run | --apply.

Closed means RESOLVED or SUPERSEDED. For an incident closed longer than RETENTION_DAYS, every evidence item becomes a
tombstone keeping its original digest, the failure event's error text is removed, and the free text of its reports
and Solution cards becomes "removed after <N> days (retention)". The audit chain, plans, approvals, executions and
feedback are never touched; one RETENTION_PURGED event records each --apply run."""

import json
from datetime import datetime, timedelta

import pytest
from sqlalchemy import select

from api import cli
from core.config import ConfigurationError, Settings
from core.evidence.integrity import IntegrityStatus, check_integrity, recorded_digests
from core.models.enums import AuditEventType, IncidentState
from core.remediation.audit import verify_audit_chain
from database.models import (ApprovalRow, AuditRow, Base, EvidenceRow, ExecutionRow, FeedbackRow, IncidentRow,
                             PlanRow, ReportRow, SolutionCardRow)
from database.retention import REMOVED, purge
from tests.api_helpers import build_api

SECRET_TEXT = "Column not found: amount_usd"  # the schema-drift log line: in evidence, reports and the card
DAYS = 180


def closed_incident(scenario: str = "schema_drift", close: bool = True):
    api = build_api(scenario=scenario)
    assert api.register().status_code == 201
    incident_id = api.triage(scenario).json()["incident_id"]
    if close:
        closed = api.post(f"/incidents/{incident_id}/manual-close", who="human-engineer", json={"note": "re-ran by hand"})
        assert closed.status_code == 200 and closed.json()["incident_state"] == "RESOLVED"
    return api, incident_id


def closed_at(api, incident_id: str) -> datetime:
    return [e.timestamp for e in api.container.audit_store.for_incident(incident_id)
            if e.event_type is AuditEventType.INCIDENT_STATE_CHANGED and e.payload["to"] in ("RESOLVED", "SUPERSEDED")][-1]


def after_retention(api, incident_id: str, seconds: int = 1) -> datetime:
    return closed_at(api, incident_id) + timedelta(days=DAYS, seconds=seconds)


def snapshot(api) -> dict[str, list[dict]]:
    with api.container.db.engine.connect() as conn:
        return {t.name: [dict(r) for r in conn.execute(select(t)).mappings()] for t in Base.metadata.sorted_tables}


def outside_the_audit(api) -> str:
    return json.dumps({k: v for k, v in snapshot(api).items() if k != AuditRow.__tablename__}, default=str)


def test_purge_dry_run_changes_nothing():
    api, incident_id = closed_incident()
    before = snapshot(api)
    result = purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id), apply=False)
    assert [i.incident_id for i in result.incidents] == [incident_id] and not result.applied
    assert result.incidents[0].evidence > 0 and result.incidents[0].reports > 0 and result.incidents[0].cards > 0
    assert snapshot(api) == before  # not one row changed, and no audit event written


def test_purge_replaces_values_with_tombstones_keeping_digests():
    api, incident_id = closed_incident()
    assert SECRET_TEXT in outside_the_audit(api)
    stored = api.container.store.get_incident(incident_id).evidence
    digests = recorded_digests(api.container.audit.events(incident_id))
    assert set(check_integrity(stored, digests).values()) == {IntegrityStatus.OK}
    # One second short of RETENTION_DAYS: nothing is purged.
    early = purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id, seconds=-1), apply=True)
    assert early.incidents == [] and SECRET_TEXT in outside_the_audit(api)

    result = purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id), apply=True)
    assert result.applied and [i.incident_id for i in result.incidents] == [incident_id]
    assert SECRET_TEXT not in outside_the_audit(api)  # evidence, incident record, reports, cards: all gone

    record = api.container.store.get_incident(incident_id)
    assert record.event.error_message is None and record.event.stack_trace is None
    by_id = {e.evidence_id: e for e in record.evidence}
    assert set(by_id) == {e.evidence_id for e in stored}  # ids kept
    for item in stored:
        tomb = by_id[item.evidence_id]
        assert tomb.value is None and tomb.raw_signal is None and tomb.normalized_signal is None
        assert tomb.description == REMOVED.format(days=DAYS)
        assert (tomb.category, tomb.source, tomb.provenance, tomb.reliability) == (
            item.category, item.source, item.provenance, item.reliability)
        assert tomb.metadata["retention_purged"]["digest"] == digests[item.evidence_id]

    report = api.container.repo.latest_report(incident_id)
    removed = REMOVED.format(days=DAYS)
    assert report.root_cause.text == removed and report.suggested_fix.claim.text == removed
    assert all(h.statement == removed for h in report.hypotheses + report.rejected_hypotheses)
    assert report.failure_category is not None and report.remediation_class and report.rerun_safety  # kept
    card = api.container.cards.latest(incident_id)
    assert card.headline == removed and card.failing_code is None and card.suggested_change is None

    # The incident still opens everywhere, showing the removal rather than failing.
    for path in (f"/triage/{incident_id}", "/reports", f"/incidents/{incident_id}/reports",
                 f"/incidents/{incident_id}/evidence-view", f"/incidents/{incident_id}/solution",
                 f"/incidents/{incident_id}/progress", f"/incidents/{incident_id}/audit"):
        response = api.get(path)
        assert response.status_code == 200, (path, response.text)
        assert SECRET_TEXT not in response.text.replace("\\", "") or path.endswith("/audit"), path

    # Purging again finds nothing more to do.
    assert purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id, 999), apply=True).incidents == []


def test_purged_evidence_checks_as_purged_not_mismatch():
    api, incident_id = closed_incident()
    with api.container.db.session() as s:  # one item edited in the database before the purge
        row = s.scalars(select(EvidenceRow).where(EvidenceRow.incident_id == incident_id).order_by(EvidenceRow.id)).first()
        edited = row.evidence_id
        row.data = {**row.data, "description": "edited after collection"}
    purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id), apply=True)
    status = check_integrity(api.container.store.get_incident(incident_id).evidence,
                             recorded_digests(api.container.audit.events(incident_id)))
    assert status.pop(edited) is IntegrityStatus.MISMATCH  # the tombstone keeps the edited item's digest
    assert status and set(status.values()) == {IntegrityStatus.PURGED}
    view = api.get(f"/incidents/{incident_id}/evidence-view")
    assert view.status_code == 200 and "PURGED" in view.text

    with api.container.db.session() as s:  # a tombstone whose kept digest is edited no longer checks as PURGED
        row = s.scalars(select(EvidenceRow).where(EvidenceRow.incident_id == incident_id,
                                                  EvidenceRow.evidence_id != edited)).first()
        meta = dict(row.data["metadata"])
        meta["retention_purged"] = {**meta["retention_purged"], "digest": "0" * 64}
        row.data, forged = {**row.data, "metadata": meta}, row.evidence_id
    status = check_integrity(api.container.store.get_incident(incident_id).evidence,
                             recorded_digests(api.container.audit.events(incident_id)))
    assert status[forged] is IntegrityStatus.MISMATCH


def test_audit_chain_verifies_after_purge():
    api, incident_id = closed_incident()
    before = {r["seq"]: r for r in snapshot(api)[AuditRow.__tablename__]}
    purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id), apply=True)
    after = {r["seq"]: r for r in snapshot(api)[AuditRow.__tablename__]}
    assert {seq: after[seq] for seq in before} == before  # no event edited or deleted
    assert len(after) == len(before) + 1
    assert verify_audit_chain(api.container.audit_store.all()).valid
    assert api.get("/audit/verify").json()["valid"] is True


def test_purge_never_touches_open_incidents():
    def open_incident(scenario: str, expected: IncidentState, escalate: bool = False):
        api, incident_id = closed_incident(scenario, close=False)
        if escalate:
            api.container.orchestrator_for_incident(incident_id)._life.escalate(incident_id, "a person decides")
        assert api.container.store.get_incident(incident_id).state is expected
        return api, incident_id

    for api, incident_id in (open_incident("schema_drift", IncidentState.MANUAL_FIX_REQUIRED),
                             open_incident("transient_recovered", IncidentState.NO_ACTION_REQUIRED),
                             open_incident("schema_drift", IncidentState.ESCALATED, escalate=True),
                             open_incident("hero_transient_network", IncidentState.AWAITING_APPROVAL)):
        before = snapshot(api)
        far = datetime.fromisoformat("2099-01-01T00:00:00+00:00")
        result = purge(api.container.db, retention_days=1, now=far, apply=True)
        assert result.incidents == []
        assert snapshot(api) == before  # nothing changed and nothing recorded


def test_purge_leaves_plans_approvals_executions_and_feedback_untouched():
    api, incident_id = closed_incident()
    assert api.post("/feedback", who="human-engineer", json={
        "incident_id": incident_id, "feedback_status": "CONFIRMED", "human_note": "right"}).status_code in (200, 201)
    kept = (PlanRow, ApprovalRow, ExecutionRow, FeedbackRow)
    before = {m.__tablename__: snapshot(api)[m.__tablename__] for m in kept}
    purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id), apply=True)
    assert {m.__tablename__: snapshot(api)[m.__tablename__] for m in kept} == before
    assert snapshot(api)[FeedbackRow.__tablename__]  # feedback was recorded and is still there


def test_purge_writes_retention_purged():
    api, incident_id = closed_incident()
    result = purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id), apply=True)
    [event] = [e for e in api.container.audit_store.all() if e.event_type is AuditEventType.RETENTION_PURGED]
    item = result.incidents[0]
    assert event.payload == {"by": "operator (CLI)", "retention_days": DAYS, "incident_ids": [incident_id],
                             "items": {"evidence": item.evidence, "reports": item.reports, "cards": item.cards}}
    assert SECRET_TEXT not in json.dumps(event.payload)


def test_superseded_incidents_are_closed_too():
    api, incident_id = closed_incident("hero_transient_network", close=False)  # AWAITING_APPROVAL
    life = api.container.orchestrator_for_incident(incident_id)._life
    life.move(incident_id, IncidentState.BLOCKED, reason="test")
    life.move(incident_id, IncidentState.SUPERSEDED, reason="test")
    result = purge(api.container.db, retention_days=DAYS, now=after_retention(api, incident_id), apply=False)
    assert [i.incident_id for i in result.incidents] == [incident_id]


def test_retention_days_zero_never_purges(capsys, monkeypatch):
    api, incident_id = closed_incident()
    before = snapshot(api)
    result = purge(api.container.db, retention_days=0, now=datetime.fromisoformat("2099-01-01T00:00:00+00:00"), apply=True)
    assert result.incidents == [] and snapshot(api) == before
    for raw in ("-1", "abc", "1.5"):
        with pytest.raises(ConfigurationError, match="RETENTION_DAYS"):
            Settings.from_env({"RETENTION_DAYS": raw})
    assert Settings.from_env({}).retention_days == 180
    assert Settings.from_env({"RETENTION_DAYS": "0"}).retention_days == 0


def test_cli_purge_dry_run_and_apply(tmp_path, monkeypatch, capsys):
    url = f"sqlite:///{(tmp_path / 'cli.db').as_posix()}"
    api = build_api(scenario="schema_drift", env={"DATABASE_URL": url})
    assert api.register().status_code == 201
    incident_id = api.triage("schema_drift").json()["incident_id"]
    api.post(f"/incidents/{incident_id}/manual-close", who="human-engineer", json={"note": "re-ran by hand"})
    monkeypatch.setattr(cli, "load_dotenv", lambda *a, **k: None)
    monkeypatch.setenv("DATABASE_URL", url)
    monkeypatch.setenv("RETENTION_DAYS", "1")
    monkeypatch.setattr(cli, "utcnow", lambda: after_retention(api, incident_id) - timedelta(days=DAYS - 1))
    assert cli.main(["purge", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert incident_id in out and "dry run: nothing was changed" in out
    assert SECRET_TEXT in outside_the_audit(api)
    assert cli.main(["purge", "--apply"]) == 0
    assert "purged 1 incident(s)" in capsys.readouterr().out
    assert SECRET_TEXT not in outside_the_audit(api)
    with pytest.raises(SystemExit):
        cli.main(["purge"])  # one of --dry-run / --apply is required
    monkeypatch.setenv("RETENTION_DAYS", "0")
    assert cli.main(["purge", "--apply"]) == 0
    assert "RETENTION_DAYS is 0" in capsys.readouterr().out


def test_limits_page_shows_retention():
    api = build_api(env={"RETENTION_DAYS": "30"})
    rows = {r["key"]: r for r in api.get("/limits").json()["limits"]}
    assert rows["retention"]["value"] == "30 days" and "purge" in rows["retention"]["beyond"]
    api0 = build_api(env={"RETENTION_DAYS": "0"})
    assert {r["key"]: r for r in api0.get("/limits").json()["limits"]}["retention"]["value"] == "never purged"
