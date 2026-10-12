"""A-02: rerun-safety markers are read from the whole task log and conflicting markers resolve to the most
conservative value, so a later, more severe marker can never be lost or outvoted by an earlier one."""

from core.evidence.conventions import TRIAGE_MARKERS, most_conservative_marker, parse_marker_values
from core.evidence.log_extraction import extract_log_excerpt
from core.models.enums import EvidenceCategory, FailureStage, TaskType, TargetWrite, TemporalLabel
from core.models.policy import TaskExecutionPolicy
from core.models.reads import ReadRequest
from core.safety.facts import extract_safety_facts
from core.safety.rerun_safety import RerunSafetyInput, evaluate_rerun_safety
from core.models.enums import ConcurrencyStatus, RerunSafety, StateMechanism
from tests.airflow_helpers import HERO_DAG, HERO_RUN, hero
from tests.factories import evidence

POLICY = TaskExecutionPolicy(task_type=TaskType.UPSERT, idempotent=True)
EARLY = "[t] INFO - [triage] target_write=none_confirmed failure_stage=pre_write"
LATE = "[t] INFO - [triage] target_write=committed failure_stage=post_write"


def reproduction_log() -> str:
    """The audit reproduction: an early marker near a warning, a later marker far from any error line."""
    lines = ["[t] INFO - start", "[t] WARNING - first connect attempt failed, retrying", EARLY]
    lines += [f"[t] INFO - progress {i}" for i in range(30)] + [LATE]
    lines += [f"[t] INFO - progress b{i}" for i in range(30)]
    lines += ["[t] ERROR - Task failed with exception", "psycopg2.OperationalError: Connection reset by peer"]
    return "\n".join(lines)


def log_item(text: str, eid: str = "log", **metadata):
    item = evidence(eid, category=EvidenceCategory.LOG, attempt_number=1)
    return item.model_copy(update={"value": {"excerpt": text}, "metadata": {**item.metadata, **metadata}})


def facts(*items):
    return extract_safety_facts(list(items), POLICY, failed_attempt=1, dq_signal=False)


def test_excerpt_alone_would_lose_the_later_marker():
    excerpt = extract_log_excerpt(reproduction_log(), max_bytes=65536).excerpt
    assert parse_marker_values(excerpt) == {"target_write": ["none_confirmed"], "failure_stage": ["pre_write"]}
    assert parse_marker_values(reproduction_log())["target_write"] == ["committed", "none_confirmed"]


def test_most_conservative_marker_order():
    assert most_conservative_marker("target_write", {"none_confirmed", "committed"}) == "committed"
    assert most_conservative_marker("target_write", {"none_confirmed", "unknown"}) == "unknown"
    assert most_conservative_marker("target_write", {"partial_possible", "partial_confirmed"}) == "partial_confirmed"
    assert most_conservative_marker("failure_stage", {"pre_write", "post_write"}) == "post_write"
    assert most_conservative_marker("failure_stage", {"pre_write", "mid_write", "post_write"}) == "mid_write"
    assert most_conservative_marker("target_write", set()) is None


def test_conflicting_markers_in_one_log_resolve_to_most_conservative():
    f = facts(log_item(EARLY + "\n" + LATE))
    assert f.target_write is TargetWrite.COMMITTED and f.failure_stage is FailureStage.POST_WRITE


def test_conflicting_markers_across_logs_resolve_to_most_conservative_whatever_the_order():
    for first, second in ((EARLY, LATE), (LATE, EARLY)):
        f = facts(log_item(first, "a"), log_item(second, "b"))
        assert f.target_write is TargetWrite.COMMITTED and f.failure_stage is FailureStage.POST_WRITE
        assert f.sources["target_write"] == ("a" if first is LATE else "b")


def test_full_log_markers_in_metadata_win_over_the_excerpt_text():
    item = log_item(EARLY, **{TRIAGE_MARKERS: {"target_write": ["committed", "none_confirmed"],
                                              "failure_stage": ["post_write", "pre_write"]}})
    assert facts(item).target_write is TargetWrite.COMMITTED


def test_malformed_metadata_markers_are_ignored_not_trusted():
    item = log_item("no markers here", **{TRIAGE_MARKERS: {"target_write": ["none_confirmed_please"],
                                                          "approve": ["true"]}})
    assert facts(item).target_write is TargetWrite.UNKNOWN


def test_adapter_reads_markers_from_the_whole_log_and_safety_stays_conservative():
    adapter, state = hero()
    entry = next(e for e in state.logs if e["task_id"] == "load" and e["try_number"] == 1)
    entry["content"] = reproduction_log()
    result = adapter.get_run_output(ReadRequest(pipeline_id=HERO_DAG, execution_id=HERO_RUN, task_id="load",
                                                attempt_number=1, investigation_cycle=1))
    log = next(e for e in result.evidence if e.category is EvidenceCategory.LOG)
    assert log.metadata[TRIAGE_MARKERS]["target_write"] == ["committed", "none_confirmed"]
    policy = POLICY.model_copy(update={"state_mechanism": StateMechanism.NONE})

    def outcome(item):
        f = extract_safety_facts([item], policy, failed_attempt=1, dq_signal=False)
        return f, evaluate_rerun_safety(RerunSafetyInput(
            policy=policy, target_write=f.target_write, failure_stage=f.failure_stage,
            concurrency=ConcurrencyStatus.NONE_CONFIRMED, retry_supported=True)).outcome

    current = log.model_copy(update={"temporal_label": TemporalLabel.CURRENT})
    f, safety = outcome(current)
    assert f.target_write is TargetWrite.COMMITTED
    assert safety is RerunSafety.SAFE_WITH_CONDITIONS  # R2, with the condition the approver must acknowledge
    # Before the fix only the excerpt was read: the same log looked SAFE (R12) and the condition was lost.
    excerpt_only = current.model_copy(update={"metadata": {k: v for k, v in current.metadata.items()
                                                           if k != TRIAGE_MARKERS}})
    assert outcome(excerpt_only)[1] is RerunSafety.SAFE
