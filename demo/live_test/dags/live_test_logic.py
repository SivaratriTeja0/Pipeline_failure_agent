"""Pure task logic for the throwaway live-test DAG (importable without Airflow, so it is unit-tested).

``load`` fails on its first attempt with a connection-reset error and succeeds after the task instance
is cleared: the first attempt leaves a marker file for its run, the retried attempt finds it.

The rerun-safety marker is logged through ``triage_marker.py``, an exact copy of ``dag_helpers/triage_marker.py`` in
this DAGs folder, the way a DAG author would use it (a test keeps the copy identical).
"""

from pathlib import Path

from triage_marker import before_first_write

MARKER_DIR = Path("/tmp/triage_live_test")


def load(run_id: str, marker_dir: Path = MARKER_DIR) -> str:
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in run_id)
    marker = marker_dir / safe
    before_first_write()  # nothing has been written yet, so this failure is a safe, pre-write failure
    if not marker.exists():
        marker_dir.mkdir(parents=True, exist_ok=True)
        marker.write_text("first attempt failed", encoding="utf-8")
        raise ConnectionResetError("server closed the connection unexpectedly: Connection reset by peer")
    return "loaded"



def load_has_failed(marker_dir: Path = MARKER_DIR) -> bool:
    """The probe DAG's sensor check: True once ``load`` has failed (its first attempt leaves a marker file). The
    sensor runs in reschedule mode, so it never holds an executor slot while waiting (Airflow 2's standalone
    SequentialExecutor runs one task at a time). The scheduler starts both DAGs; nothing here triggers anything."""
    return marker_dir.is_dir() and any(marker_dir.iterdir())
