"""Stored-evidence integrity (SPEC L1: evidence is immutable after collection).

When an evidence item is first stored, a digest of its content is recorded in the hash-chained audit log
(EVIDENCE_STORED). Reading it back, the digest is recomputed: a direct database edit shows up as MISMATCH, and an
item with no recorded digest (stored before this check existed) is NOT_RECORDED. Callers treat anything but OK as
untrusted: never as DIRECT cause-cleared evidence, and never as input to a new investigation cycle.
"""

from collections.abc import Iterable
from enum import Enum

from core.canonical import canonical_hash
from core.models.audit import AuditEvent
from core.models.enums import AuditEventType, ContentKind
from core.models.evidence import EvidenceItem

EVIDENCE_DIGESTS = "evidence_digests"


class IntegrityStatus(str, Enum):
    OK = "OK"
    MISMATCH = "MISMATCH"
    NOT_RECORDED = "NOT_RECORDED"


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


def check_integrity(items: Iterable[EvidenceItem], digests: dict[str, str]) -> dict[str, IntegrityStatus]:
    out: dict[str, IntegrityStatus] = {}
    for item in items:
        recorded = digests.get(item.evidence_id)
        out[item.evidence_id] = (IntegrityStatus.NOT_RECORDED if recorded is None else
                                 IntegrityStatus.OK if recorded == evidence_digest(item) else IntegrityStatus.MISMATCH)
    return out
