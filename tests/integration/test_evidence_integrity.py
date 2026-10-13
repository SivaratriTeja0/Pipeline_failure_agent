"""Stored evidence cannot be altered after collection without being detected (SPEC L1: evidence is immutable).

- In memory: copies stay frozen (``model_copy`` included), so a relabelled item is still read-only.
- In the store: both stores are append-only per evidence id (the first version is kept); the repository has no
  update or delete path for evidence; the report copy cannot be rewritten through ``update_latest_report``.
- In the database: a content digest of every item is recorded in the hash-chained audit log when it is first stored
  (EVIDENCE_STORED). A direct database edit is detected (MISMATCH), and anything not verifiable is not trusted:
  it is shown as such, treated as INFERRED, and left out of re-investigation.
"""

import re
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import select

from actions.store import InMemoryHealingStore
from core.evidence.conventions import BASIS_DIRECT, BASIS_INFERRED, CAUSE_CLEARED_BASIS, SHARED_RESOURCE
from core.evidence.integrity import IntegrityStatus, check_integrity, evidence_digest, recorded_digests
from core.models.enums import AuditEventType, EvidenceCategory, Reliability, TemporalLabel
from database.models import EvidenceRow
from tests.factories import evidence
from tests.integration.test_guided_fix import card_of, diagnose, guided_api

REPO = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------- in memory


def test_model_copy_keeps_evidence_frozen():
    e = evidence("e1", metadata={"k": [1]})
    for copied in (e.model_copy(update={"metadata": {"k": [1, 2]}, "value": {"v": [1]}}),
                   e.model_copy(update={"temporal_label": TemporalLabel.HISTORICAL}), e.model_copy(deep=True)):
        with pytest.raises(TypeError):
            copied.metadata["k"].append(3)
        with pytest.raises((TypeError, ValueError)):
            copied.reliability = Reliability.LOW
    with pytest.raises(TypeError):
        e.model_copy(update={"value": {"v": [1]}}).value["v"].append(2)


def test_freshness_labelling_returns_frozen_items():
    from agent.evidence_pipeline import EvidencePipeline
    from core.evidence.freshness import FreshnessContext

    ctx = FreshnessContext(pipeline_id="p", execution_id="run-1", attempt_number=1, investigation_cycle=1,
                           now=datetime(2026, 10, 9, tzinfo=timezone.utc))
    labelled = EvidencePipeline.label([evidence("e1", metadata={"k": [1]})], ctx)
    with pytest.raises(TypeError):
        labelled[0].metadata["freshness_reason"] = "edited"


# ---------------------------------------------------------------- in the store


def _record(api, incident_id):
    return api.container.store.get_incident(incident_id)


@pytest.mark.parametrize("kind", ["sql", "memory"])
def test_both_stores_keep_the_first_version_of_an_evidence_item(kind):
    api, _ = guided_api(live=False)
    record = _record(api, diagnose(api))
    store = api.container.store if kind == "sql" else InMemoryHealingStore()
    if kind == "memory":
        store.save_incident(record)
    first = record.evidence[0]
    altered = first.model_copy(update={"reliability": Reliability.LOW, "description": "rewritten"})
    extra = evidence("e-new", execution_id=first.execution_id)
    store.save_incident(record.model_copy(update={"evidence": [altered, *record.evidence[1:], extra]}))
    stored = {e.evidence_id: e for e in store.get_incident(record.incident_id).evidence}
    assert stored[first.evidence_id] == first, "the first stored version is kept"
    assert "e-new" in stored, "new evidence is still appended"


def test_no_code_path_updates_or_deletes_stored_evidence():
    source = (REPO / "database" / "repository.py").read_text(encoding="utf-8")
    uses = [ln.strip() for ln in source.splitlines() if "EvidenceRow" in ln]
    allowed = re.compile(r"^(from database\.models import|EvidenceRow,|s\.add\(EvidenceRow\(|known = set\(s\.scalars\("
                         r"select\(EvidenceRow\.evidence_id\)|rows = s\.scalars\(select\(EvidenceRow\))")
    assert uses and all(allowed.search(u) for u in uses), uses
    assert not re.search(r"delete\(\s*EvidenceRow|update\(\s*EvidenceRow", source)


def test_the_report_copy_of_evidence_cannot_be_rewritten():
    api, _ = guided_api(live=False)
    incident_id = diagnose(api)
    for field in ("evidence", "remediation_plan", "rerun_safety"):
        with pytest.raises(ValueError):
            api.container.repo.update_latest_report(incident_id, **{field: None})
    assert api.container.repo.update_latest_report(incident_id, human_note="checked").human_note == "checked"


# ---------------------------------------------------------------- in the database: digests in the audit chain


def test_a_digest_of_every_item_is_recorded_when_it_is_first_stored():
    api, _ = guided_api(live=False)
    incident_id = diagnose(api)
    stored = _record(api, incident_id).evidence
    events = api.container.audit_store.for_incident(incident_id)
    assert any(e.event_type is AuditEventType.EVIDENCE_STORED for e in events)
    digests = recorded_digests(events)
    assert set(digests) == {e.evidence_id for e in stored}
    assert all(digests[e.evidence_id] == evidence_digest(e) for e in stored)
    assert set(check_integrity(stored, digests).values()) == {IntegrityStatus.OK}
    assert api.get("/audit/verify").json()["valid"] is True


def _tamper(api, incident_id, evidence_id, **changes):
    with api.container.store._db.session() as s:
        row = s.scalars(select(EvidenceRow).where(EvidenceRow.incident_id == incident_id,
                                                  EvidenceRow.evidence_id == evidence_id)).one()
        data = dict(row.data)
        meta = {**data["metadata"], **changes.pop("metadata", {})}
        row.data = {**data, **changes, "metadata": meta}


def test_a_direct_database_edit_is_detected_and_fails_closed():
    api, _ = guided_api(live=False)
    incident_id = diagnose(api)
    pool = next(e for e in _record(api, incident_id).evidence if SHARED_RESOURCE in e.metadata)
    _tamper(api, incident_id, pool.evidence_id, reliability="HIGH", metadata={CAUSE_CLEARED_BASIS: BASIS_DIRECT})

    stored = {e.evidence_id: e for e in _record(api, incident_id).evidence}
    assert stored[pool.evidence_id].reliability is Reliability.HIGH  # the database really was edited
    status = check_integrity(list(stored.values()), recorded_digests(api.container.audit_store.for_incident(incident_id)))
    assert status[pool.evidence_id] is IntegrityStatus.MISMATCH

    shown = {c["evidence_id"]: c for c in card_of(api, incident_id)["plan"]["cause_cleared"]}
    assert shown[pool.evidence_id]["integrity"] == "MISMATCH"
    assert shown[pool.evidence_id]["basis"] == BASIS_INFERRED, "an edited DIRECT is never shown as DIRECT"

    orch = api.container.orchestrator_for_incident(incident_id)
    trusted = orch.trusted_evidence(incident_id)
    assert pool.evidence_id not in {e.evidence_id for e in trusted}
    assert any(e.event_type is AuditEventType.EVIDENCE_INTEGRITY_FAILED
               and pool.evidence_id in e.payload["evidence_ids"] for e in api.container.audit_store.for_incident(incident_id))


def test_evidence_without_a_recorded_digest_is_not_trusted():
    items = [evidence("legacy", metadata={CAUSE_CLEARED_BASIS: BASIS_DIRECT})]
    assert check_integrity(items, {}) == {"legacy": IntegrityStatus.NOT_RECORDED}


def test_the_digest_survives_a_database_round_trip():
    e = evidence("e1", category=EvidenceCategory.RUN_HISTORY, metadata={"nested": {"a": [1, {"b": "c"}]}},
                 timestamp=datetime(2026, 10, 9, 1, 2, 3, 456789, tzinfo=timezone.utc))
    from core.models.evidence import EvidenceItem
    import json
    assert evidence_digest(EvidenceItem.model_validate(json.loads(e.model_dump_json()))) == evidence_digest(e)
