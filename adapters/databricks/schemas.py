"""Databricks Jobs API 2.2 response models (read side), with only the fields the adapter uses.

Field names follow the Jobs API 2.2 reference and the Databricks SDK for Python (databricks/sdk/service/jobs.py):
runs/get, runs/list, runs/get-output, jobs/list, jobs/get. Unknown fields are ignored; a missing field is None,
never a guessed value. Times are epoch milliseconds in the API; ``end_time`` is 0 while a run is still running.

State mapping to the agent's orchestration states (the selector, re-validation and verification use these):
  deprecated ``state.result_state`` (still returned, and the only field that says UPSTREAM_FAILED):
    SUCCESS                      -> success
    FAILED, TIMEDOUT             -> failed
    UPSTREAM_FAILED, UPSTREAM_CANCELED -> upstream_failed
    CANCELED                     -> canceled      (not clearable: a person stopped it)
    EXCLUDED, DISABLED           -> skipped
    SUCCESS_WITH_FAILURES        -> success_with_failures (not clearable)
    MAXIMUM_CONCURRENT_RUNS_REACHED -> skipped
  no result yet, by ``state.life_cycle_state``: QUEUED/PENDING/BLOCKED/WAITING_FOR_RETRY -> queued, RUNNING/
  TERMINATING -> running, SKIPPED -> skipped, INTERNAL_ERROR -> failed. Anything else -> "unknown" (never clearable).
"""

from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

_RESULT_STATES = {
    "SUCCESS": "success",
    "FAILED": "failed",
    "TIMEDOUT": "failed",
    "UPSTREAM_FAILED": "upstream_failed",
    "UPSTREAM_CANCELED": "upstream_failed",
    "CANCELED": "canceled",
    "EXCLUDED": "skipped",
    "DISABLED": "skipped",
    "MAXIMUM_CONCURRENT_RUNS_REACHED": "skipped",
    "SUCCESS_WITH_FAILURES": "success_with_failures",
}
_LIFE_CYCLE_STATES = {
    "QUEUED": "queued",
    "PENDING": "queued",
    "BLOCKED": "queued",
    "WAITING_FOR_RETRY": "queued",
    "RUNNING": "running",
    "TERMINATING": "running",
    "SKIPPED": "skipped",
    "INTERNAL_ERROR": "failed",
}
ACTIVE_STATES = frozenset({"queued", "running"})


def from_millis(value: Any) -> datetime | None:
    """Epoch milliseconds -> aware UTC datetime. 0, None or anything unreadable -> None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        return None
    return datetime.fromtimestamp(value / 1000, tz=UTC)


def to_millis(value: datetime) -> int:
    return int(value.timestamp() * 1000)


class _Model(BaseModel):
    model_config = ConfigDict(extra="ignore")


class RunState(_Model):
    life_cycle_state: str | None = None
    result_state: str | None = None
    state_message: str | None = None


class TerminationDetails(_Model):
    code: str | None = None
    type: str | None = None
    message: str | None = None


class RunStatus(_Model):
    state: str | None = None
    termination_details: TerminationDetails | None = None


class TaskDependency(_Model):
    task_key: str


def orchestration_state(state: RunState | None) -> str:
    """The agent's state for a Databricks run or task run (see the module docstring)."""
    if state is None:
        return "unknown"
    if state.result_state:
        return _RESULT_STATES.get(state.result_state, "unknown")
    return _LIFE_CYCLE_STATES.get(state.life_cycle_state or "", "unknown")


class TaskRun(_Model):
    task_key: str
    run_id: int | None = None
    attempt_number: int | None = None
    state: RunState | None = None
    status: RunStatus | None = None
    start_time: int | None = None
    end_time: int | None = None
    depends_on: list[TaskDependency] = Field(default_factory=list)
    run_if: str | None = None
    existing_cluster_id: str | None = None
    job_cluster_key: str | None = None
    environment_key: str | None = None

    @property
    def orchestration_state(self) -> str:
        return orchestration_state(self.state)

    @property
    def try_number(self) -> int | None:
        """attempt_number is 0 for the first attempt; the agent counts tries from 1, like Airflow."""
        return None if self.attempt_number is None else self.attempt_number + 1

    @property
    def started(self) -> datetime | None:
        return from_millis(self.start_time)

    @property
    def ended(self) -> datetime | None:
        return from_millis(self.end_time)

    @property
    def compute(self) -> str:
        """The compute the task ran on, as the job defines it: a cluster id, a job cluster, an environment
        (serverless), or "serverless" when none is named."""
        if self.existing_cluster_id:
            return f"cluster {self.existing_cluster_id}"
        if self.job_cluster_key:
            return f"job cluster {self.job_cluster_key}"
        if self.environment_key:
            return f"environment {self.environment_key}"
        return "serverless"


class RepairHistoryItem(_Model):
    type: str | None = None
    id: int | None = None
    task_run_ids: list[int] = Field(default_factory=list)
    start_time: int | None = None
    end_time: int | None = None


class Run(_Model):
    job_id: int | None = None
    run_id: int
    run_name: str | None = None
    run_type: str | None = None
    trigger: str | None = None
    state: RunState | None = None
    status: RunStatus | None = None
    start_time: int | None = None
    end_time: int | None = None
    tasks: list[TaskRun] = Field(default_factory=list)
    repair_history: list[RepairHistoryItem] = Field(default_factory=list)
    next_page_token: str | None = None

    @property
    def orchestration_state(self) -> str:
        return orchestration_state(self.state)

    @property
    def started(self) -> datetime | None:
        return from_millis(self.start_time)

    @property
    def ended(self) -> datetime | None:
        return from_millis(self.end_time)

    @property
    def latest_repair_id(self) -> int | None:
        """The id of the run's latest repair (repair_history items of type REPAIR); None = never repaired."""
        ids = [item.id for item in self.repair_history if item.type == "REPAIR" and item.id is not None]
        return max(ids) if ids else None


class RunList(_Model):
    runs: list[Run] = Field(default_factory=list)
    has_more: bool | None = None
    next_page_token: str | None = None


class JobTaskSettings(_Model):
    task_key: str
    depends_on: list[TaskDependency] = Field(default_factory=list)
    description: str | None = None
    notebook_task: dict[str, Any] | None = None
    spark_python_task: dict[str, Any] | None = None
    python_wheel_task: dict[str, Any] | None = None
    sql_task: dict[str, Any] | None = None
    run_job_task: dict[str, Any] | None = None
    condition_task: dict[str, Any] | None = None
    max_retries: int | None = None
    timeout_seconds: int | None = None
    run_if: str | None = None

    @property
    def kind(self) -> str | None:
        """The task type, by which of the documented task fields is set (e.g. notebook_task)."""
        for name in ("notebook_task", "spark_python_task", "python_wheel_task", "sql_task", "run_job_task",
                     "condition_task"):
            if getattr(self, name) is not None:
                return name
        return None


class JobSettings(_Model):
    name: str | None = None
    tasks: list[JobTaskSettings] = Field(default_factory=list)
    max_concurrent_runs: int | None = None
    schedule: dict[str, Any] | None = None
    timeout_seconds: int | None = None


class Job(_Model):
    job_id: int
    settings: JobSettings = Field(default_factory=JobSettings)
    next_page_token: str | None = None

    @property
    def name(self) -> str:
        return self.settings.name or str(self.job_id)

    @property
    def is_paused(self) -> bool | None:
        status = (self.settings.schedule or {}).get("pause_status")
        return None if status is None else status == "PAUSED"


class JobList(_Model):
    jobs: list[Job] = Field(default_factory=list)
    has_more: bool | None = None
    next_page_token: str | None = None


class NotebookOutput(_Model):
    result: str | None = None
    truncated: bool | None = None


class RunOutput(_Model):
    error: str | None = None
    error_trace: str | None = None
    logs: str | None = None
    logs_truncated: bool | None = None
    notebook_output: NotebookOutput | None = None
