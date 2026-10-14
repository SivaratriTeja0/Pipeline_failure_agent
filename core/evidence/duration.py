"""Duration reading (Phase 2.5, B-04): how long the failed attempt ran, compared with recent successful runs.

A deterministic reading of facts the adapter read from the orchestrator, recorded on the evidence item (metadata
``duration_reading``). It never decides a category, rerun safety or a plan; it is evidence the investigator weighs.
Its main use: a timeout of a sensor means the task waited for something upstream that did not arrive, not that the
network failed.

Task heartbeats are not read: neither Airflow 2's nor Airflow 3's REST API exposes a heartbeat per task instance
(only scheduler, triggerer and job heartbeats, which describe the system now, not the failed task then).
"""

from enum import Enum
from statistics import median

from pydantic import BaseModel

MIN_HISTORY = 3          # fewer successful runs than this is no history
LONGER_RATIO = 2.0       # at least this many times the median ...
LONGER_MIN_SECONDS = 60  # ... and at least this much longer in absolute terms


class DurationReading(str, Enum):
    SENSOR_WAIT = "SENSOR_WAIT"                # a sensor ran until it gave up waiting
    LONGER_THAN_USUAL = "LONGER_THAN_USUAL"    # ran far longer than its recent successful runs
    USUAL_LENGTH = "USUAL_LENGTH"              # ran about as long as usual before failing
    NO_HISTORY = "NO_HISTORY"                  # too few successful runs to compare with
    UNREADABLE = "UNREADABLE"                  # the failed attempt's duration was not available


class DurationResult(BaseModel):
    reading: DurationReading
    detail: str
    failed_seconds: float | None = None
    median_seconds: float | None = None
    ratio: float | None = None
    compared_runs: int = 0


def human_duration(seconds: float) -> str:
    total = int(round(seconds))
    hours, rest = divmod(total, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f"{hours}h {minutes}m"
    return f"{minutes}m {secs}s" if minutes else f"{secs}s"


def is_sensor(operator: str | None) -> bool:
    return bool(operator) and operator.rsplit(".", 1)[-1].endswith("Sensor")


def read_duration(*, failed_seconds: float | None, operator: str | None,
                  recent_seconds: list[float]) -> DurationResult:
    recent = [s for s in recent_seconds if s is not None and s >= 0]
    if failed_seconds is None or failed_seconds < 0:
        return DurationResult(reading=DurationReading.UNREADABLE, compared_runs=len(recent),
                              detail="The failed attempt's duration could not be read, so it was not compared.")
    ran = human_duration(failed_seconds)
    if is_sensor(operator):
        return DurationResult(reading=DurationReading.SENSOR_WAIT, failed_seconds=failed_seconds,
                              compared_runs=len(recent),
                              detail=(f"The task is a sensor ({operator}); it waited {ran} before failing. A sensor that "
                                      "times out was waiting for something upstream that did not arrive in time."))
    if len(recent) < MIN_HISTORY:
        return DurationResult(reading=DurationReading.NO_HISTORY, failed_seconds=failed_seconds,
                              compared_runs=len(recent),
                              detail=(f"The failed attempt ran {ran}; only {len(recent)} recent successful run(s) were "
                                      f"found, fewer than {MIN_HISTORY}, so it was not compared."))
    mid = float(median(recent))
    ratio = failed_seconds / mid if mid > 0 else None
    longer = (ratio is None or ratio >= LONGER_RATIO) and failed_seconds - mid >= LONGER_MIN_SECONDS
    reading = DurationReading.LONGER_THAN_USUAL if longer else DurationReading.USUAL_LENGTH
    how = "far longer than" if longer else "about as long as"
    return DurationResult(reading=reading, failed_seconds=failed_seconds, median_seconds=mid, ratio=ratio,
                          compared_runs=len(recent),
                          detail=(f"The failed attempt ran {ran}, {how} the median of {human_duration(mid)} over "
                                  f"{len(recent)} recent successful runs."))
