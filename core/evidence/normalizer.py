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
    # Phase 2.2 (Part E, amended)
    IMPORT_FAILURE = "IMPORT_FAILURE"
    PROCESS_KILLED = "PROCESS_KILLED"
    DISK_FULL = "DISK_FULL"
    TLS_FAILURE = "TLS_FAILURE"
    LOCK_CONTENTION = "LOCK_CONTENTION"
    UNDEFINED_CONNECTION = "UNDEFINED_CONNECTION"
    MISSING_VARIABLE = "MISSING_VARIABLE"
    WORKER_LOST = "WORKER_LOST"
    ZOMBIE_TASK = "ZOMBIE_TASK"
    INVALID_PARAMETER_VALUE = "INVALID_PARAMETER_VALUE"  # Part E, added 2026-11-09
    UNRECOGNIZED = "UNRECOGNIZED"


# Each pattern covers the Part E phrases plus common real-world spellings of the same signal
# (Postgres, MySQL, SQL Server, Spark, AWS/S3, Airflow, dbt), so CamelCase exception names and
# vendor error codes are recognized, not only lowercase prose.
# Table order matters: normalize() reports signals in this order and the first is the default reading. The specific
# signals come first, before the generic ones the same line may also match ("Lock wait timeout exceeded" is lock
# contention, not a network timeout; "Disk quota exceeded" is a full disk, not an API quota).
_PATTERNS: tuple[tuple[NormalizedSignal, re.Pattern[str]], ...] = (
    (
        NormalizedSignal.IMPORT_FAILURE,
        re.compile(r"\b(?:ImportError|ModuleNotFoundError)\b|no\s+module\s+named\s|cannot\s+import\s+name\s",
                   re.IGNORECASE),
    ),
    (
        NormalizedSignal.PROCESS_KILLED,
        re.compile(r"return\s+code\s+-9\b|exit\s+code\s+137\b|\bSIGKILL\b|^\s*Killed\s*$",
                   re.IGNORECASE | re.MULTILINE),
    ),
    (
        NormalizedSignal.DISK_FULL,
        re.compile(r"no\s+space\s+left\s+on\s+device|\bENOSPC\b|disk\s+quota\s+exceeded", re.IGNORECASE),
    ),
    (
        NormalizedSignal.TLS_FAILURE,
        re.compile(r"certificate\s+verify\s+failed|\bCERTIFICATE_VERIFY_FAILED\b|\bSSL(?:CertVerification)?Error\b"
                   r"|certificate\s+has\s+expired", re.IGNORECASE),
    ),
    (
        NormalizedSignal.LOCK_CONTENTION,
        re.compile(r"deadlock\s+detected|\bDeadlockDetected\b|could\s+not\s+obtain\s+lock"
                   r"|lock\s+wait\s+timeout\s+exceeded|\bLockNotAvailable\b", re.IGNORECASE),
    ),
    (
        NormalizedSignal.UNDEFINED_CONNECTION,
        re.compile(r"conn_id\s+[`'\"]?[\w.-]+[`'\"]?\s+is(?:n'?t|\s+not)\s+defined", re.IGNORECASE),
    ),
    (
        NormalizedSignal.MISSING_VARIABLE,
        # Airflow 2: "Variable x does not exist"; Airflow 3: "VARIABLE_NOT_FOUND: ... Variable x not found"
        re.compile(r"\bVARIABLE_NOT_FOUND\b"
                   r"|\bVariable\s+[`'\"]?[\w.-]+[`'\"]?\s+(?:does\s+not\s+exist|not\s+found)", re.IGNORECASE),
    ),
    (
        NormalizedSignal.WORKER_LOST,
        re.compile(r"\bWorkerLostError\b|\bworker\s+(?:was\s+)?lost\b|\bpod\s+\S+\s+(?:was\s+)?evicted\b"
                   r"|\bpod\s+evicted\b|the\s+node\s+was\s+low\s+on\s+resource", re.IGNORECASE),
    ),
    (
        # Part E (2026-11-09): only the error code a platform API returns (e.g. Databricks). Case-sensitive on purpose:
        # an HTTP 400, "Bad Request" or "must be specified" alone never matches.
        NormalizedSignal.INVALID_PARAMETER_VALUE,
        re.compile(r"\bINVALID_PARAMETER_VALUE\b"),
    ),
    (
        NormalizedSignal.ZOMBIE_TASK,
        re.compile(r"detected\s+(?:as\s+)?zombie|\bzombie\s+(?:job|task)\b|killed\s+externally", re.IGNORECASE),
    ),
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
            r"|\bNoSuch(?:Key|Bucket)\b|\bTABLE_OR_VIEW_NOT_FOUND\b|invalid\s+object\s+name"
            # Databricks: a missing notebook or workspace object
            r"|\bnotebook\s+not\s+found\b|\bRESOURCE_DOES_NOT_EXIST\b",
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
