"""Raw-signal normalization (spec Part E). Raw text is always preserved alongside the signal."""

import re
from dataclasses import dataclass
from enum import Enum


class NormalizedSignal(str, Enum):
    SCHEMA_COLUMN_MISMATCH = "SCHEMA_COLUMN_MISMATCH"
    AUTHORIZATION_FAILURE = "AUTHORIZATION_FAILURE"
    RESOURCE_MEMORY_FAILURE = "RESOURCE_MEMORY_FAILURE"
    NETWORK_CONNECTIVITY_FAILURE = "NETWORK_CONNECTIVITY_FAILURE"
    TIMEOUT = "TIMEOUT"
    MISSING_OBJECT = "MISSING_OBJECT"
    QUOTA_EXCEEDED = "QUOTA_EXCEEDED"
    DQ_GATE_FAILURE = "DQ_GATE_FAILURE"
    UPSTREAM_FAILED = "UPSTREAM_FAILED"
    DUPLICATE_KEY = "DUPLICATE_KEY"
    UNRECOGNIZED = "UNRECOGNIZED"


# Each pattern covers the Part E phrases plus common real-world spellings of the same signal
# (Postgres, MySQL, SQL Server, Spark, AWS/S3, Airflow, dbt), so CamelCase exception names and
# vendor error codes are recognized, not only lowercase prose.
_PATTERNS: tuple[tuple[NormalizedSignal, re.Pattern[str]], ...] = (
    (
        NormalizedSignal.SCHEMA_COLUMN_MISMATCH,
        re.compile(
            r"column\s+\S*\s*not\s+found|cannot\s+resolve\s+(?:column|'|\")|unresolved\s+column"
            r"|invalid\s+column\s+(?:reference|name)|column\s+not\s+found|\bUNRESOLVED_COLUMN\b"
            r"|column\s+\S+\s+(?:of\s+relation\s+\S+\s+)?does\s+not\s+exist|no\s+such\s+column|unknown\s+column",
            re.IGNORECASE,
        ),
    ),
    (
        NormalizedSignal.AUTHORIZATION_FAILURE,
        re.compile(
            r"permission\s+denied|access\s*denied|403\s+forbidden|401\s+unauthori[sz]ed"
            r"|insufficient\s+privileges?|not\s+authori[sz]ed|authentication\s+failed"
            r"|invalid\s+credentials|(?:token|credentials?|password)\s+(?:has\s+)?expired|\bExpiredToken\b",
            re.IGNORECASE,
        ),
    ),
    (
        NormalizedSignal.RESOURCE_MEMORY_FAILURE,
        re.compile(
            r"out\s+of\s+memory|OutOfMemory|\bOOM(?:Killed)?\b|memory\s+limit\s+exceeded|\bMemoryError\b"
            r"|cannot\s+allocate\s+memory|java\s+heap\s+space|GC\s+overhead\s+limit\s+exceeded",
            re.IGNORECASE,
        ),
    ),
    (
        NormalizedSignal.NETWORK_CONNECTIVITY_FAILURE,
        re.compile(
            r"connection\s+refused|connection\s+reset|unable\s+to\s+connect"
            r"|\bECONNREFUSED\b|\bECONNRESET\b|connection\s+aborted|broken\s+pipe|no\s+route\s+to\s+host"
            r"|network\s+is\s+unreachable|name\s+or\s+service\s+not\s+known|could\s+not\s+resolve\s+host"
            r"|temporary\s+failure\s+in\s+name\s+resolution|server\s+closed\s+the\s+connection\s+unexpectedly"
            r"|remote\s+end\s+closed\s+connection",
            re.IGNORECASE,
        ),
    ),
    (
        NormalizedSignal.TIMEOUT,
        re.compile(r"\btime[d]?\s?out\b|\btimeout\b|Timeout(?:Error|Exception)?\b|\bETIMEDOUT\b"
                   r"|deadline\s+exceeded", re.IGNORECASE),
    ),
    (
        NormalizedSignal.MISSING_OBJECT,
        re.compile(
            r"table\s+(?:\S+\s+){0,3}not\s+found|object\s+(?:\S+\s+){0,2}does\s+not\s+exist"
            r"|(?:table|relation|schema|database)\s+\S+\s+does(?:\s+not|n'?t)\s+exist|no\s+such\s+table"
            r"|\bNoSuch(?:Key|Bucket)\b|\bTABLE_OR_VIEW_NOT_FOUND\b|invalid\s+object\s+name",
            re.IGNORECASE,
        ),
    ),
    (
        NormalizedSignal.QUOTA_EXCEEDED,
        re.compile(r"quota\s+exceeded|rate\s+limit|\bthrottl(?:ed|ing)\b|Throttling|too\s+many\s+requests"
                   r"|resource[\s_]+exhausted|\bSlowDown\b", re.IGNORECASE),
    ),
    (
        NormalizedSignal.DQ_GATE_FAILURE,
        re.compile(r"\bDQ\s+gate\s+failed|expectation\s+failed"
                   r"|data\s+quality\s+(?:check|gate|rule|test)\s+failed|failure\s+in\s+test\s+\w+",
                   re.IGNORECASE),
    ),
    (
        NormalizedSignal.UPSTREAM_FAILED,
        re.compile(r"\bupstream_failed\b|upstream\s+tasks?\s+(?:has\s+|have\s+)?failed", re.IGNORECASE),
    ),
    (
        NormalizedSignal.DUPLICATE_KEY,
        re.compile(r"duplicate\s+key|unique\s+constraint|duplicate\s+entry|primary\s+key\s+constraint"
                   r"|unique\s+key\s+constraint", re.IGNORECASE),
    ),
)


@dataclass(frozen=True)
class SignalMatch:
    raw_signal: str
    normalized_signal: NormalizedSignal
    matched_text: str


def _matching_line(text: str, start: int) -> str:
    line_start = text.rfind("\n", 0, start) + 1
    line_end = text.find("\n", start)
    return text[line_start : len(text) if line_end == -1 else line_end].strip()


def normalize(text: str) -> list[SignalMatch]:
    """Return one match per distinct normalized signal found, in table order.

    ``raw_signal`` is the full original line containing the first match (never rewritten).
    """
    matches: list[SignalMatch] = []
    for signal, pattern in _PATTERNS:
        found = pattern.search(text)
        if found:
            matches.append(
                SignalMatch(
                    raw_signal=_matching_line(text, found.start()),
                    normalized_signal=signal,
                    matched_text=found.group(0),
                )
            )
    return matches


def signature_patterns() -> tuple[re.Pattern[str], ...]:
    """Patterns usable as 'matching signatures' for log extraction."""
    return tuple(p for _, p in _PATTERNS)
