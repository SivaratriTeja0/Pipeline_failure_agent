"""DatabricksReadClient: GET-only access to the Databricks Jobs API 2.2 (SPEC Z3.3, Phase 3).

Endpoints (Jobs API 2.2 reference and the Databricks SDK for Python, databricks/sdk/service/jobs.py):
  GET /api/2.2/jobs/list               jobs visible to the read identity (limit <= 100, page_token)
  GET /api/2.2/jobs/get                one job's settings, tasks and their depends_on (job_id, page_token)
  GET /api/2.2/jobs/runs/list          runs, of one job or of every job when job_id is omitted (limit <= 25,
                                       page_token, active_only, completed_only, expand_tasks, start_time_from/to in
                                       epoch milliseconds)
  GET /api/2.2/jobs/runs/get           one run with its task runs (run_id, include_history, page_token; arrays are
                                       paginated past 100 elements)
  GET /api/2.2/jobs/runs/get-output    one task run's error, error_trace and logs (run_id of the task run; the API
                                       returns at most 5 MB)

Uses the connection's read credentials only (a personal access token, sent as a bearer token by the guarded HTTP
client). Three guards keep it read-only, as for Airflow (SPEC B4, I29):
1. the only method that performs HTTP is ``_get``, which calls ``httpx.Client.get``;
2. a request event hook refuses any non-GET request before it leaves the process;
3. an architecture test asserts this module contains no other HTTP verb.
Databricks reads need no POST, so the read-only POST list (Z3.2) is empty for this platform.

Every identifier is validated (job and run ids are positive integers) before it is put in a request.
"""

from datetime import datetime
from typing import Any, TypeVar

import httpx
from pydantic import BaseModel, ValidationError

from adapters.base.interfaces import AdapterError
from adapters.databricks.schemas import Job, JobList, Run, RunList, RunOutput, TaskRun, to_millis
from core.logging_setup import get_logger

_log = get_logger(__name__)

API_PREFIX = "/api/2.2/jobs"
JOBS_PAGE_SIZE = 100  # jobs/list: at most 100
RUNS_PAGE_SIZE = 25  # runs/list: at most 25
_MAX_PAGES = 40
_MAX_OUTPUT_TEXT = 1_000_000  # characters kept from each of error_trace and logs (the API sends at most 5 MB)

M = TypeVar("M", bound=BaseModel)


class DatabricksUnavailableError(AdapterError):
    """Network failure, timeout, 429 or 5xx: Databricks cannot be read right now."""


class DatabricksAuthError(AdapterError):
    """401/403 from Databricks."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class DatabricksNotFoundError(AdapterError):
    """404, or 400 for an id Databricks does not know (runs/get-output answers 400 for an invalid run_id)."""


class DatabricksResponseError(AdapterError):
    """Unexpected status or a response that does not match the API contract."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class ReadOnlyViolation(RuntimeError):
    """A non-GET request was attempted through the read client."""


def _enforce_get(request: httpx.Request) -> None:
    if request.method != "GET":
        raise ReadOnlyViolation(f"read client refused {request.method} {request.url.path}")


def numeric_id(value: Any, kind: str) -> int:
    """A job or run id: a positive integer, given as an int or as a string of digits. Anything else raises."""
    if isinstance(value, bool):
        raise ValueError(f"invalid {kind}: {value!r}")
    if isinstance(value, int) and value > 0:
        return value
    if isinstance(value, str) and value.isdigit() and len(value) <= 19 and int(value) > 0:
        return int(value)
    raise ValueError(f"invalid {kind}: {value!r}")


class DatabricksReadClient:
    api_version = "2.2"

    def __init__(self, http: httpx.Client) -> None:
        hooks = dict(http.event_hooks)
        hooks["request"] = [*hooks.get("request", []), _enforce_get]
        http.event_hooks = hooks
        self._http = http

    # ------------------------------------------------------------------ the only HTTP call

    def _get(self, path: str, params: dict[str, Any] | None = None) -> httpx.Response:
        try:
            response = self._http.get(path, params=params, headers={"Accept": "application/json"})
        except ReadOnlyViolation:
            raise
        except httpx.TransportError as exc:
            _log.warning("databricks_unreachable", extra={"path": path, "error": type(exc).__name__})
            raise DatabricksUnavailableError(f"Databricks unreachable: {type(exc).__name__}") from exc
        status = response.status_code
        if status in (401, 403):
            raise DatabricksAuthError(f"Databricks refused the read credentials ({status}) for {path}", status)
        if status == 404 or (status == 400 and path.endswith("/runs/get-output")):
            raise DatabricksNotFoundError(f"not found: {path}")
        if status == 429 or status >= 500:
            raise DatabricksUnavailableError(f"Databricks error {status} for {path}")
        if status != 200:
            raise DatabricksResponseError(f"unexpected status {status} for {path}", status)
        return response

    def _get_model(self, model: type[M], path: str, params: dict[str, Any] | None = None) -> M:
        response = self._get(path, params)
        try:
            return model.model_validate(response.json())
        except (ValueError, ValidationError) as exc:
            raise DatabricksResponseError(f"response for {path} does not match {model.__name__} "
                                          f"({type(exc).__name__})") from None  # the cause keeps body text

    # ------------------------------------------------------------------ endpoints

    def version(self) -> JobList:
        """Reachability and the read account: one job listed (GET). Named like the Airflow client's probe."""
        return self.list_jobs_page(limit=1)

    def list_jobs_page(self, *, limit: int = JOBS_PAGE_SIZE, page_token: str | None = None,
                       expand_tasks: bool = False) -> JobList:
        params: dict[str, Any] = {"limit": min(max(int(limit), 1), JOBS_PAGE_SIZE)}
        if expand_tasks:
            params["expand_tasks"] = "true"
        if page_token:
            params["page_token"] = page_token
        return self._get_model(JobList, f"{API_PREFIX}/list", params)

    def list_jobs(self, cap: int = 1000) -> tuple[list[Job], bool]:
        """Jobs visible to the read identity, in pages of 100, at most ``cap``: (jobs, whether there are more)."""
        jobs: list[Job] = []
        token: str | None = None
        for _ in range(_MAX_PAGES):
            page = self.list_jobs_page(limit=min(JOBS_PAGE_SIZE, cap - len(jobs)), page_token=token)
            jobs += page.jobs
            token = page.next_page_token
            if not token or not page.jobs or len(jobs) >= cap:
                break
        return jobs[:cap], bool(token)

    def get_job(self, job_id: int | str) -> Job:
        """One job with every task (task arrays are paginated past 100 elements; pages are joined)."""
        params: dict[str, Any] = {"job_id": numeric_id(job_id, "job_id")}
        job = self._get_model(Job, f"{API_PREFIX}/get", params)
        token, pages = job.next_page_token, 1
        while token and pages < _MAX_PAGES:
            more = self._get_model(Job, f"{API_PREFIX}/get", {**params, "page_token": token})
            job.settings.tasks += more.settings.tasks
            token, pages = more.next_page_token, pages + 1
        if token:
            raise DatabricksResponseError(f"job {params['job_id']} has more task pages than the read limit")
        return job

    def get_run(self, run_id: int | str) -> Run:
        """One run with all its task runs and its repair history (arrays paginated past 100 elements)."""
        params: dict[str, Any] = {"run_id": numeric_id(run_id, "run_id"), "include_history": "true"}
        run = self._get_model(Run, f"{API_PREFIX}/runs/get", params)
        token, pages = run.next_page_token, 1
        while token and pages < _MAX_PAGES:
            more = self._get_model(Run, f"{API_PREFIX}/runs/get", {**params, "page_token": token})
            run.tasks += more.tasks
            run.repair_history += more.repair_history
            token, pages = more.next_page_token, pages + 1
        if token:
            raise DatabricksResponseError(f"run {params['run_id']} has more task pages than the read limit")
        return run

    def list_runs(self, *, job_id: int | str | None = None, active_only: bool = False,
                  completed_only: bool = False, start_time_from: datetime | None = None, expand_tasks: bool = False,
                  limit: int = RUNS_PAGE_SIZE) -> list[Run]:
        """Runs, newest first, of one job or (``job_id`` None) of every job the read identity can see, at most
        ``limit`` (read in pages of 25)."""
        if active_only and completed_only:
            raise ValueError("active_only and completed_only cannot both be set")
        params: dict[str, Any] = {"limit": min(max(int(limit), 1), RUNS_PAGE_SIZE)}
        if job_id is not None:
            params["job_id"] = numeric_id(job_id, "job_id")
        if active_only:
            params["active_only"] = "true"
        if completed_only:
            params["completed_only"] = "true"
        if expand_tasks:
            params["expand_tasks"] = "true"
        if start_time_from is not None:
            params["start_time_from"] = to_millis(start_time_from)
        runs: list[Run] = []
        token: str | None = None
        for _ in range(_MAX_PAGES):
            page = self._get_model(RunList, f"{API_PREFIX}/runs/list",
                                   {**params, **({"page_token": token} if token else {})})
            runs += page.runs
            token = page.next_page_token
            if not token or not page.runs or len(runs) >= limit:
                break
        return runs[:limit]

    def get_task_output(self, task: TaskRun) -> RunOutput:
        """One task run's output: error, error_trace and logs (GET runs/get-output with the task run's id)."""
        output = self._get_model(RunOutput, f"{API_PREFIX}/runs/get-output",
                                 {"run_id": numeric_id(task.run_id, "task run_id")})
        for name in ("error_trace", "logs"):
            text = getattr(output, name)
            if text is not None and len(text) > _MAX_OUTPUT_TEXT:
                setattr(output, name, text[-_MAX_OUTPUT_TEXT:])
        return output

    def close(self) -> None:
        self._http.close()
