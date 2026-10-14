"""Phase 2.1a: the one-line marker helper for DAG authors (dag_helpers/triage_marker.py).

The helper is copied into a DAG repository, so it is standalone (standard library only). Every line it logs, in
Airflow's own log format, is exactly what the agent accepts as the [triage] marker, and through the agent it gives the
rerun-safety facts it claims. A write that fails inside ``writing()`` never logs "committed". The onboarding and the
Solution card point DAG authors to it.
"""

import ast
import io
import logging
from pathlib import Path

import pytest

from core.evidence.conventions import MARKER_RE, parse_marker_values, parse_markers
from dag_helpers import triage_marker
from tests.healing_helpers import build

HELPER = Path(triage_marker.__file__)
AIRFLOW_FORMAT = "[%(asctime)s] {%(filename)s:%(lineno)d} %(levelname)s - %(message)s"


@pytest.fixture
def airflow_log():
    """Capture what the helper logs, formatted the way Airflow writes a task log."""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter(AIRFLOW_FORMAT))
    logger = logging.getLogger(triage_marker.LOGGER_NAME)
    logger.addHandler(handler)
    old_level = logger.level
    logger.setLevel(logging.INFO)
    yield stream
    logger.removeHandler(handler)
    logger.setLevel(old_level)


@pytest.mark.parametrize("call, target_write, stage", [
    (triage_marker.before_first_write, "none_confirmed", "pre_write"),
    (triage_marker.write_started, "partial_possible", "mid_write"),
    (triage_marker.write_committed, "committed", "post_write"),
])
def test_each_call_logs_one_line_the_agent_accepts(airflow_log, call, target_write, stage):
    call()
    lines = airflow_log.getvalue().splitlines()
    assert len(lines) == 1 and MARKER_RE.search(lines[0]), lines
    assert parse_markers(lines[0]) == {"target_write": target_write, "failure_stage": stage}


def test_writing_logs_started_then_committed_only_when_the_write_succeeds(airflow_log):
    with triage_marker.writing():
        pass
    assert parse_marker_values(airflow_log.getvalue()) == {"target_write": ["committed", "partial_possible"],
                                                           "failure_stage": ["mid_write", "post_write"]}


def test_a_write_that_fails_inside_writing_never_logs_committed(airflow_log):
    with pytest.raises(OSError):
        with triage_marker.writing():
            raise OSError("disk full")
    assert parse_marker_values(airflow_log.getvalue()) == {"target_write": ["partial_possible"],
                                                           "failure_stage": ["mid_write"]}


def test_the_helper_is_standalone_standard_library_only():
    tree = ast.parse(HELPER.read_text(encoding="utf-8"))
    imported = {(n.module or "").split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    imported |= {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    assert imported <= {"logging", "contextlib", "collections", "typing", "__future__"}, imported


def _helper_lines(*calls) -> str:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("[2026-10-09T00:02:41+00:00] {%(filename)s:%(lineno)d} "
                                           "%(levelname)s - %(message)s"))
    logger = logging.getLogger(triage_marker.LOGGER_NAME)
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        for call in calls:
            call()
    finally:
        logger.removeHandler(handler)
    return stream.getvalue()


@pytest.mark.parametrize("calls, expected", [
    ((triage_marker.before_first_write,), "SAFE"),                                  # failed before writing
    ((triage_marker.before_first_write, triage_marker.write_started), "UNKNOWN"),   # failed mid-write
])
def test_through_the_agent_the_helper_gives_the_rerun_safety_it_claims(calls, expected):
    lines = _helper_lines(*calls)

    def mutate(state) -> None:
        for log in state.logs:
            kept = [ln for ln in log["content"].splitlines() if "[triage]" not in ln]
            log["content"] = "\n".join(kept[:1] + lines.splitlines() + kept[1:]) + "\n"

    h = build(mutate=mutate)
    assert h.triage.report.rerun_safety.value == expected


def test_onboarding_and_the_solution_card_point_dag_authors_to_the_helper():
    from core.onboarding import MARKER_TIP
    from core.remediation import solution_card

    for text in (MARKER_TIP, solution_card._MARKER_STEP):
        assert "dag_helpers/triage_marker.py" in text and "before_first_write()" in text
