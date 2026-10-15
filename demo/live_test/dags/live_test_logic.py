"""Pure task logic for the throwaway live-test DAGs (importable without Airflow, so it is unit-tested).

``load`` fails on its first attempt with a connection-reset error and succeeds after the task instance
is cleared: the first attempt leaves a file for its DAG and run, the retried attempt finds it. Files are kept per DAG
because every ``@once`` DAG in the kit gets the same run id.

The rerun-safety marker is logged through ``triage_marker.py``, an exact copy of ``dag_helpers/triage_marker.py`` in
this DAGs folder, the way a DAG author would use it (a test keeps the copy identical). The declared DAG logs no
marker: its write state is unknown, so the agent blocks a rerun until the owner declares the task idempotent.
"""

from pathlib import Path

from triage_marker import before_first_write

MARKER_DIR = Path("/tmp/triage_live_test")
HERO_DAG = "triage_live_test"
DECLARED_DAG = "triage_live_declared"
UPSTREAM_DAG = "triage_live_upstream"
PROBE_WAITS_FOR = (HERO_DAG, DECLARED_DAG)
# The sensor pair: the downstream sensor gives up after SENSOR_TIMEOUT_SECONDS; the upstream export retries itself
# only after UPSTREAM_RETRY_DELAY_SECONDS, so the sensor times out first and the upstream succeeds AFTER that failure
# (the agent's DIRECT cause-cleared evidence for a declared upstream dependency).
SENSOR_TIMEOUT_SECONDS = 60
UPSTREAM_RETRY_DELAY_SECONDS = 180


def _attempt_file(marker_dir: Path, dag_id: str, run_id: str) -> Path:
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in run_id)
    return marker_dir / dag_id / safe


def load(run_id: str, dag_id: str = HERO_DAG, marker: bool = True, marker_dir: Path = MARKER_DIR) -> str:
    attempt = _attempt_file(marker_dir, dag_id, run_id)
    if marker:
        before_first_write()  # nothing has been written yet, so this failure is a safe, pre-write failure
    if not attempt.exists():
        attempt.parent.mkdir(parents=True, exist_ok=True)
        attempt.write_text("first attempt failed", encoding="utf-8")
        raise ConnectionResetError("server closed the connection unexpectedly: Connection reset by peer")
    return "loaded"


def export(run_id: str, marker_dir: Path = MARKER_DIR) -> str:
    """The upstream DAG's task: fails on its first attempt, succeeds on Airflow's own automatic retry (no clear)."""
    attempt = _attempt_file(marker_dir, UPSTREAM_DAG, run_id)
    if not attempt.exists():
        attempt.parent.mkdir(parents=True, exist_ok=True)
        attempt.write_text("first attempt failed", encoding="utf-8")
        raise RuntimeError("source export not ready yet; Airflow will retry this task")
    return "exported"


def load_has_failed(marker_dir: Path = MARKER_DIR, dag_ids: tuple[str, ...] = PROBE_WAITS_FOR) -> bool:
    """The probe DAG's sensor check: True once ``load`` has failed in every DAG in ``dag_ids`` (each first attempt
    leaves a file). The probe's later success in the shared pool is then cause-cleared evidence for all of them. The
    sensor runs in reschedule mode, so it never holds an executor slot while waiting (Airflow 2's standalone
    SequentialExecutor runs one task at a time). The scheduler starts the DAGs; nothing here triggers anything."""
    return all((marker_dir / dag).is_dir() and any((marker_dir / dag).iterdir()) for dag in dag_ids)
