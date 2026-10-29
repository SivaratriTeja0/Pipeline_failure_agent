"""Stored-evidence integrity (SPEC L1: evidence is immutable after collection).

When an evidence item is first stored, a digest of its content is recorded in the hash-chained audit log
(EVIDENCE_STORED). Reading it back, the digest is recomputed: a direct database edit shows up as MISMATCH, and an
item with no recorded digest (stored before this check existed) is NOT_RECORDED. A tombstone left by the retention
purge (SPEC Part X) is PURGED when the digest it kept equals the recorded one, and MISMATCH otherwise. Callers treat
anything but OK as untrusted: never as DIRECT cause-cleared evidence, and never as input to a new investigation cycle.
"""

from collections.abc import Iterable
from enum import Enum

from core.canonical import canonical_hash
from core.models.audit import AuditEvent
from core.models.enums import AuditEventType, ContentKind
from core.models.evidence import EvidenceItem

EVIDENCE_DIGESTS = "evidence_digests"
RETENTION_PURGED = "retention_purged"  # metadata key of a tombstone: {"digest": ..., "purged_at": ...}


class IntegrityStatus(str, Enum):
    OK = "OK"
    MISMATCH = "MISMATCH"
    NOT_RECORDED = "NOT_RECORDED"
    PURGED = "PURGED"  # its text was removed by retention; the digest it kept matches the recorded one


def evidence_digest(item: EvidenceItem) -> str:
    """A TEXT item is digested without ``content_kind`` (added with SPEC Part H), so evidence stored before the field
    existed still verifies; a DAG_CODE_EXCERPT item's digest covers it."""
    data = item.model_dump(mode="json")
    if item.content_kind is ContentKind.TEXT:
        data.pop("content_kind")
    return canonical_hash(data)


def recorded_digests(events: Iterable[AuditEvent]) -> dict[str, str]:
    """The first digest recorded for each evidence id (the version that was stored)."""
    digests: dict[str, str] = {}
    for event in events:
        if event.event_type is AuditEventType.EVIDENCE_STORED:
            for evidence_id, digest in (event.payload.get(EVIDENCE_DIGESTS) or {}).items():
                digests.setdefault(str(evidence_id), str(digest))
    return digests


def kept_digest(item: EvidenceItem) -> str | None:
    """The digest a retention tombstone kept, or None for an item that is not a tombstone."""
    marker = item.metadata.get(RETENTION_PURGED)
    return str(marker.get("digest")) if isinstance(marker, dict) and marker.get("digest") else None


def check_integrity(items: Iterable[EvidenceItem], digests: dict[str, str]) -> dict[str, IntegrityStatus]:
    out: dict[str, IntegrityStatus] = {}
    for item in items:
        recorded = digests.get(item.evidence_id)
        kept = kept_digest(item)
        if recorded is None:
            out[item.evidence_id] = IntegrityStatus.NOT_RECORDED
        elif kept is not None:
            out[item.evidence_id] = IntegrityStatus.PURGED if kept == recorded else IntegrityStatus.MISMATCH
        else:
            out[item.evidence_id] = IntegrityStatus.OK if recorded == evidence_digest(item) else IntegrityStatus.MISMATCH
    return out
