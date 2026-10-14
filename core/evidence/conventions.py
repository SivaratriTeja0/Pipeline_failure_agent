"""Platform-neutral evidence conventions that deterministic code may rely on.

Adapters describe observed facts in ``EvidenceItem.metadata`` using these keys, so core logic
never parses platform-specific payloads:

- ``observed_task_states``: list of {task_id, map_index, attempt, state} for the incident's task.
- ``concurrency``: "NONE_CONFIRMED" | "OVERLAP_CONFIRMED" (other active runs of the pipeline).
- ``cause_cleared_candidate``: bool - the item may show that the failure cause has changed.
- ``dq_result``: {gate_failed, target_corrupted, bad_records_quarantined} from a DQ system.
- ``cause_cleared_for``: optional list of failure-category values the cause-cleared candidate
  speaks to (e.g. an overlapping run that finished only shows a CONCURRENCY cause cleared).
- ``fix_attestation``: bool - a human attested a manual fix (MEDIUM reliability; not proof).
- ``later_task_runs``: {successes: int, failures: [{dag_run_id, try_number, end_date, signals}]} - instances
  of the failed task in other runs after the failure; used to confirm (or refute) a manual fix.
- ``cause_cleared_basis``: "DIRECT" | "INFERRED" (SPEC L1). Set by deterministic adapter code when the item is
  collected: DIRECT observes the failed thing or the exact thing it depended on; INFERRED observes something
  that only shares a resource with it. Anything else, or a missing value, is INFERRED.
- ``shared_resource``: for an INFERRED item, the shared resource in plain words (e.g. "pool 'default_pool'").
- ``same_task_later``: on an INFERRED item, what was checked about the failed task itself: {task_id, read (later
  runs of it read), read_limit, later_successes (run ids, any interval)}. Absent means it was not checked.

Pipelines may also emit instrumentation markers in their own task logs, one per line:

    [triage] target_write=none_confirmed failure_stage=pre_write

Markers are accepted only from CURRENT, HIGH-reliability LOG evidence of the failed attempt
(the platform's own log), are parsed by a strict pattern, and are never taken from LLM output.
Adapters parse them from the full fetched log (``triage_markers`` metadata), not from the bounded
excerpt, which may drop marker lines. When markers disagree the most conservative value wins.
They are an opt-in convention: a pipeline that does not emit them yields UNKNOWN facts.
"""

import re
from collections.abc import Mapping
from typing import Any

OBSERVED_TASK_STATES = "observed_task_states"
CONCURRENCY = "concurrency"
CAUSE_CLEARED_CANDIDATE = "cause_cleared_candidate"
DQ_RESULT = "dq_result"
CAUSE_CLEARED_FOR = "cause_cleared_for"
FIX_ATTESTATION = "fix_attestation"
LATER_TASK_RUNS = "later_task_runs"
CAUSE_CLEARED_BASIS = "cause_cleared_basis"
SHARED_RESOURCE = "shared_resource"
SAME_TASK_LATER = "same_task_later"
# Phase 2.5: the duration reading of the failed attempt (core/evidence/duration.py), set by adapter code.
DURATION_READING = "duration_reading"
# Phase 2.6: the declared upstream dependency an UPSTREAM item reports on (core/evidence/upstream.py).
DECLARED_DEPENDENCY = "declared_dependency"
BASIS_DIRECT = "DIRECT"
BASIS_INFERRED = "INFERRED"


def cause_cleared_basis(metadata: Mapping[str, Any]) -> str:
    """DIRECT only for the exact value "DIRECT"; missing or unrecognised means INFERRED (SPEC L1)."""
    return BASIS_DIRECT if metadata.get(CAUSE_CLEARED_BASIS) == BASIS_DIRECT else BASIS_INFERRED

# Failure categories whose cause a person fixes outside the system (spec L1 manual rows). Fresh evidence
# of the same task succeeding later can show such a fix worked; an attestation alone never does.
MANUAL_FIX_CATEGORIES = frozenset({"SOURCE_SCHEMA_DRIFT", "CODE_LOGIC_BUG", "CONFIGURATION",
                                   "SECURITY_AUTHORIZATION", "VOLUME_ANOMALY"})

# Line prefix: optional [timestamp] groups, an optional logger source tag such as Airflow's
# "{logging_mixin.py:190}", and an optional "LEVEL - ". Nothing else may precede the marker.
MARKER_RE = re.compile(
    r"^(?:\[[^\]\n]*\]\s*)*(?:\{[\w.\-]+:\d+\}\s*)?(?:[A-Z]+\s+-\s+)?\[triage\]((?:\s+[a-z_]+=[a-z_]+)+)\s*$",
    re.MULTILINE)
_PAIR_RE = re.compile(r"([a-z_]+)=([a-z_]+)")

MARKER_VALUES: dict[str, frozenset[str]] = {
    "target_write": frozenset({"none_confirmed", "committed", "partial_confirmed", "partial_possible", "unknown"}),
    "failure_stage": frozenset({"pre_write", "mid_write", "post_write", "unknown"}),
}


# Evidence metadata key: every valid marker value an adapter found in the FULL task log (not the excerpt),
# as {key: [values]}. Facts are resolved from all of them, most conservative first.
TRIAGE_MARKERS = "triage_markers"

# Most conservative first. Writes only move forward, so the furthest write progress any marker reports is the
# truth for target_write; any stage other than pre_write is more conservative than pre_write.
MARKER_SEVERITY: dict[str, tuple[str, ...]] = {
    "target_write": ("committed", "partial_confirmed", "partial_possible", "unknown", "none_confirmed"),
    "failure_stage": ("mid_write", "post_write", "unknown", "pre_write"),
}


def parse_markers(text: str) -> dict[str, str]:
    """Return the last valid value for each known marker key. Unknown keys/values are ignored."""
    found: dict[str, str] = {}
    for match in MARKER_RE.finditer(text):
        for key, value in _PAIR_RE.findall(match.group(1)):
            if key in MARKER_VALUES and value in MARKER_VALUES[key]:
                found[key] = value
    return found


def parse_marker_values(text: str) -> dict[str, list[str]]:
    """Every valid value of each known marker key in ``text`` (sorted, unique)."""
    found: dict[str, set[str]] = {}
    for match in MARKER_RE.finditer(text):
        for key, value in _PAIR_RE.findall(match.group(1)):
            if key in MARKER_VALUES and value in MARKER_VALUES[key]:
                found.setdefault(key, set()).add(value)
    return {key: sorted(values) for key, values in found.items()}


def most_conservative_marker(key: str, values: set[str]) -> str | None:
    """The most conservative of ``values`` for ``key`` (None if none is valid)."""
    return next((v for v in MARKER_SEVERITY[key] if v in values), None)
