"""Retention (SPEC Part X): remove the text of incidents closed longer than RETENTION_DAYS.

Closed means RESOLVED or SUPERSEDED, the two states with no exit (C12), from the time of the audit event that moved
the incident there. For each such incident:

- every evidence item (the evidence table and the incident record's attestations; the copies inside its reports)
  becomes a tombstone: description, value, raw_signal, normalized_signal and metadata are removed, and the metadata
  keeps only the item's original digest, so the integrity check reports PURGED rather than MISMATCH;
- the failure event's error_message and stack_trace are removed;
- the free text of its reports and Solution cards becomes REMOVED.

Audit events, plans, approvals, executions and feedback are never touched. Each applied run appends one
RETENTION_PURGED event; a dry run writes nothing. The operator runs this (python -m api.cli purge); the server never
purges by itself.
"""

from datetime import datetime, timedelta
from typing import Any

from pydantic import BaseModel
from sqlalchemy import select

from core.evidence.integrity import RETENTION_PURGED, evidence_digest, kept_digest
from core.models.enums import AuditEventType, IncidentState
from core.models.evidence import EvidenceItem
from core.models.guided import SolutionCard
from core.models.report import UniversalTriageReport
from core.remediation.audit import AuditLog
from database.models import AuditRow, EvidenceRow, IncidentRow, ReportRow, SolutionCardRow
from database.repository import Database, SqlAuditStore

CLOSED_STATES = frozenset({IncidentState.RESOLVED, IncidentState.SUPERSEDED})
REMOVED = "removed after {days} days (retention)"
AUDIT_KEY = "retention"
BY = "operator (CLI)"


class PurgedIncident(BaseModel):
    incident_id: str
    closed_at: datetime
    evidence: int
    reports: int
    cards: int


class PurgeResult(BaseModel):
    retention_days: int
    applied: bool
    incidents: list[PurgedIncident]


def tombstone(item: EvidenceItem, removed: str, now: datetime) -> EvidenceItem:
    """The item without its text, keeping the digest of the item as it was stored. A tombstone stays as it is."""
    if kept_digest(item) is not None:
        return item
    return item.model_copy(update={
        "description": removed, "value": None, "raw_signal": None, "normalized_signal": None,
        "metadata": {RETENTION_PURGED: {"digest": evidence_digest(item), "purged_at": now.isoformat()}}})


def _tomb_json(data: dict[str, Any], removed: str, now: datetime) -> dict[str, Any]:
    item = tombstone(EvidenceItem.model_validate(data), removed, now)
    # model_copy skips validation: rebuild so the frozen value/metadata are plain JSON again
    return EvidenceItem.model_validate(item.model_dump(mode="json")).model_dump(mode="json")


def _claim(claim: dict[str, Any], removed: str) -> dict[str, Any]:
    return {**claim, "text": removed}


def purged_report(data: dict[str, Any], removed: str, now: datetime) -> dict[str, Any]:
    report = dict(data)
    for key in ("root_cause", "primary_failure"):
        report[key] = _claim(report[key], removed)
    for key in ("contributing_causes", "downstream_symptoms"):
        report[key] = [_claim(c, removed) for c in report.get(key) or []]
    report["suggested_fix"] = {**report["suggested_fix"], "claim": _claim(report["suggested_fix"]["claim"], removed)}
    for key in ("hypotheses", "rejected_hypotheses"):
        report[key] = [{**h, "statement": removed, "missing_evidence": []} for h in report.get(key) or []]
    report["evidence"] = [_tomb_json(e, removed, now) for e in report.get("evidence") or []]
    report["tool_calls"] = [{**t, "arguments": {}, "decision": ""} for t in report.get("tool_calls") or []]
    report["investigation_cycles"] = [{**c, "outcome": ""} for c in report.get("investigation_cycles") or []]
    report["impact"] = removed if report.get("impact") else ""
    report["limitations"] = [removed] if report.get("limitations") else []
    report["missing_evidence"] = []
    for key in ("human_note", "actual_root_cause"):
        report[key] = removed if report.get(key) else None
    return UniversalTriageReport.model_validate(report).model_dump(mode="json")


def purged_card(data: dict[str, Any], removed: str) -> dict[str, Any]:
    card = dict(data)
    card["headline"] = removed
    card["plain_cause"] = _claim(card["plain_cause"], removed)
    card["steps"] = [_claim(s, removed) for s in card.get("steps") or []]
    card["suggested_change"] = None
    card["suggested_change_suppressed"] = removed
    card["failing_code"] = None
    card["risks"] = []
    card["limitations"] = [removed] if card.get("limitations") else []
    return SolutionCard.model_validate(card).model_dump(mode="json")


def _purged_incident(data: dict[str, Any], removed: str, now: datetime) -> dict[str, Any]:
    event = {**data["event"], "error_message": None, "stack_trace": None}
    return {**data, "event": event,
            "attestations": [_tomb_json(a, removed, now) for a in data.get("attestations") or []]}


def _closed_at(events: list[dict[str, Any]]) -> datetime | None:
    """When the incident entered its closed state: the last state change into RESOLVED or SUPERSEDED."""
    closing = [e for e in events if e["event_type"] == AuditEventType.INCIDENT_STATE_CHANGED.value
               and e["payload"].get("to") in {s.value for s in CLOSED_STATES}]
    return datetime.fromisoformat(closing[-1]["timestamp"]) if closing else None


def _already_purged(s) -> set[str]:
    done: set[str] = set()
    for row in s.scalars(select(AuditRow).where(AuditRow.incident_id == AUDIT_KEY)):
        if row.event_type == AuditEventType.RETENTION_PURGED.value:
            done.update(row.data["payload"].get("incident_ids") or [])
    return done


def purge(db: Database, *, retention_days: int, now: datetime, apply: bool) -> PurgeResult:
    """List (apply=False) or purge (apply=True) every incident closed longer than ``retention_days`` before ``now``.
    retention_days=0 never purges anything. One transaction: either every listed incident is purged, or none."""
    result = PurgeResult(retention_days=retention_days, applied=apply, incidents=[])
    if retention_days <= 0:
        return result
    removed = REMOVED.format(days=retention_days)
    cutoff = now - timedelta(days=retention_days)
    with db.session() as s:
        done = _already_purged(s)
        closed = s.scalars(select(IncidentRow).where(IncidentRow.state.in_([st.value for st in CLOSED_STATES]))
                           .order_by(IncidentRow.incident_id))
        for incident in closed:
            if incident.incident_id in done:
                continue
            events = [r.data for r in s.scalars(select(AuditRow).where(AuditRow.incident_id == incident.incident_id)
                                                .order_by(AuditRow.seq))]
            when = _closed_at(events)
            if when is None or not when < cutoff:  # no closing event recorded: never purged (fail safe)
                continue
            evidence = list(s.scalars(select(EvidenceRow).where(EvidenceRow.incident_id == incident.incident_id)))
            reports = list(s.scalars(select(ReportRow).where(ReportRow.incident_id == incident.incident_id)))
            cards = list(s.scalars(select(SolutionCardRow).where(SolutionCardRow.incident_id == incident.incident_id)))
            result.incidents.append(PurgedIncident(
                incident_id=incident.incident_id, closed_at=when,
                evidence=len(evidence) + len(incident.data.get("attestations") or []),
                reports=len(reports), cards=len(cards)))
            if not apply:
                continue
            incident.data = _purged_incident(incident.data, removed, now)
            for row in evidence:
                row.data = _tomb_json(row.data, removed, now)
            for row in reports:
                row.data = purged_report(row.data, removed, now)
            for row in cards:
                row.data = purged_card(row.data, removed)
        if not apply:
            s.rollback()
    if apply and result.incidents:
        AuditLog(SqlAuditStore(db), clock=lambda: now).record(
            incident_id=AUDIT_KEY, actor="SYSTEM", event_type=AuditEventType.RETENTION_PURGED,
            payload={"by": BY, "retention_days": retention_days,
                     "incident_ids": [i.incident_id for i in result.incidents],
                     "items": {"evidence": sum(i.evidence for i in result.incidents),
                               "reports": sum(i.reports for i in result.incidents),
                               "cards": sum(i.cards for i in result.incidents)}})
    return result
