"""AirflowReadClient: GET-only access to the Airflow stable REST API: v1 (Airflow 2.x) and v2 (Airflow 3.x).

v2 differences handled here (verified against apache/airflow:3.3.2, docs/airflow_compat.md): health lives at
``/monitor/health``; task logs are served only as JSON (``text/plain`` gets 406), so they are rendered back into
the classic line format, with the structured ``error_detail`` turned into a normal traceback. v2 accepts only
bearer tokens (a JWT from ``POST /auth/token``); this client never obtains one itself, because that is a POST.

Uses AIRFLOW_READ_* credentials only. Three independent guards keep it read-only:
1. the only method that performs HTTP is ``_get``, which calls ``httpx.Client.get``;
2. a request event hook refuses any non-GET request before it leaves the process;
3. an architecture test asserts this module contains no other HTTP verb.

Every path parameter is validated against a strict pattern and URL-encoded.
"""

import json
import re
from datetime import datetime
from typing import Any, TypeVar
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ValidationError

from adapters.airflow.schemas import (
    AirflowDag,
    AirflowDagCollection,
    AirflowDagDetail,
    AirflowDagRun,
    AirflowDagRunCollection,
    AirflowTask,
    AirflowTaskCollection,
    AirflowTaskInstance,
    AirflowTaskInstanceCollection,
    HealthInfo,
    VersionInfo,
)
from adapters.base.interfaces import AdapterError
from core.logging_setup import get_logger
from core.models.base import PIPELINE_ID_RE, RUN_ID_RE, TASK_ID_RE

_log = get_logger(__name__)

SUPPORTED_API_VERSIONS = frozenset({"v1", "v2"})
FAKE_AIRFLOW_HEADER = "x-fake-airflow"
_PAGE_SIZE = 100
_MAX_PAGES = 50

M = TypeVar("M", bound=BaseModel)


# v1 file tokens are URL-safe signed values; the DAG file itself is capped at 512 KB after decoding (Part H).
_FILE_TOKEN_RE = re.compile(r"[A-Za-z0-9_\-.=]{1,2048}")
_MAX_SOURCE_RESPONSE_BYTES = 2 * 1024 * 1024


class AirflowUnavailableError(AdapterError):
    """Network failure, timeout or 5xx: Airflow cannot be read right now."""


class AirflowAuthError(AdapterError):
    """401/403 from Airflow."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class AirflowNotFoundError(AdapterError):
    """404 from Airflow."""


class AirflowResponseError(AdapterError):
    """Unexpected status or a response that does not match the API contract."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class ReadOnlyViolation(RuntimeError):
    """A non-GET request was attempted through the read client."""


class AirflowReadConfig(BaseModel):
    base_url: str
    api_version: str = "v1"
    username: str | None = None
    password: str | None = None
    token: str | None = None
    timeout_seconds: float = 15.0
    max_log_bytes: int = 200_000


def _enforce_get(request: httpx.Request) -> None:
    if request.method != "GET":
        raise ReadOnlyViolation(f"read client refused {request.method} {request.url.path}")


def _seg(value: str, pattern: Any, kind: str) -> str:
    if not isinstance(value, str) or not pattern.match(value):
        raise ValueError(f"invalid {kind}: {value!r}")
    return quote(value, safe="")


def _iso(value: datetime) -> str:
    return value.isoformat()


def _render_error_detail(details: Any) -> list[str]:
    lines: list[str] = []
    for exc in details if isinstance(details, list) else []:
        if not isinstance(exc, dict):
            continue
        lines.append("Traceback (most recent call last):")
        for frame in exc.get("frames") or []:
            if isinstance(frame, dict):
                lines.append(f'  File "{frame.get("filename")}", line {frame.get("lineno")}, in {frame.get("name")}')
        lines.append(f"{exc.get('exc_type')}: {exc.get('exc_value')}")
        lines += _render_error_detail(exc.get("exceptions"))
    return lines


def render_v2_log(payload: Any) -> str:
    """Airflow 3 structured task log -> the classic text shape (``[ts] {file.py:N} LEVEL - message``), so the
    pre-classifier, log extraction and the ``[triage]`` marker parser see the same text as on Airflow 2."""
    if not isinstance(payload, dict) or not isinstance(payload.get("content"), list):
        raise ValueError("not a v2 log payload")
    lines: list[str] = []
    for entry in payload["content"]:
        if not isinstance(entry, dict):
            lines.append(str(entry))
            continue
        prefix = f"[{entry['timestamp']}] " if entry.get("timestamp") else ""
        if entry.get("filename") and entry.get("lineno") is not None:
            prefix += f"{{{entry['filename']}:{entry['lineno']}}} "
        if entry.get("level"):
            prefix += f"{str(entry['level']).upper()} - "
        lines.append(f"{prefix}{entry.get('event', '')}")
        lines += _render_error_detail(entry.get("error_detail"))
    return "\n".join(lines) + "\n"


class LogText(BaseModel):
    text: str
    truncated: bool
    original_bytes: int


class AirflowReadClient:
    def __init__(self, config: AirflowReadConfig, http: httpx.Client | None = None) -> None:
        if config.api_version not in SUPPORTED_API_VERSIONS:
            raise ValueError(
                f"AIRFLOW_API_VERSION={config.api_version!r} is not supported; endpoints are verified "
                f"only for {sorted(SUPPORTED_API_VERSIONS)} (v1: Airflow 2.x, v2: Airflow 3.x)"
            )
        self._config = config
        self.api_version = config.api_version
        self._prefix = f"/api/{config.api_version}"
        if http is None:
            auth: httpx.Auth | None = None
            headers: dict[str, str] = {"Accept": "application/json"}
            if config.token:
                headers["Authorization"] = f"Bearer {config.token}"
            elif config.username and config.password:
                auth = httpx.BasicAuth(config.username, config.password)
            http = httpx.Client(base_url=config.base_url, auth=auth, headers=headers,
                                timeout=config.timeout_seconds)
        hooks = dict(http.event_hooks)
        hooks["request"] = [*hooks.get("request", []), _enforce_get]
        http.event_hooks = hooks
        self._http = http
        self.fake_airflow_detected = False

    # ------------------------------------------------------------------ the only HTTP call

    def _get(self, path: str, params: dict[str, Any] | None = None, accept: str = "application/json") -> httpx.Response:
        url = f"{self._prefix}{path}"
        try:
            response = self._http.get(url, params=params, headers={"Accept": accept})
        except ReadOnlyViolation:
            raise
        except httpx.TransportError as exc:
            _log.warning("airflow_unreachable", extra={"path": path, "error": type(exc).__name__})
            raise AirflowUnavailableError(f"Airflow unreachable: {type(exc).__name__}") from exc
        if response.headers.get(FAKE_AIRFLOW_HEADER):
            self.fake_airflow_detected = True
        status = response.status_code
        if status in (401, 403):
            raise AirflowAuthError(f"Airflow refused read credentials ({status}) for {path}", status)
        if status == 404:
            raise AirflowNotFoundError(f"not found: {path}")
        if status >= 500:
            raise AirflowUnavailableError(f"Airflow error {status} for {path}")
        if status != 200:
            raise AirflowResponseError(f"unexpected status {status} for {path}", status)
        return response

    def _get_model(self, model: type[M], path: str, params: dict[str, Any] | None = None) -> M:
        response = self._get(path, params)
        try:
            return model.model_validate(response.json())
        except (ValueError, ValidationError) as exc:
            raise AirflowResponseError(f"response for {path} does not match {model.__name__} "
                                       f"({type(exc).__name__})") from None  # the cause keeps body text

    # ------------------------------------------------------------------ endpoints

    def health(self) -> HealthInfo:
        return self._get_model(HealthInfo, "/monitor/health" if self._config.api_version == "v2" else "/health")

    def version(self) -> VersionInfo:
        return self._get_model(VersionInfo, "/version")

    def get_dag(self, dag_id: str) -> AirflowDag:
        return self._get_model(AirflowDag, f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}")

    def list_dags(self, limit: int = 100, offset: int = 0) -> AirflowDagCollection:
        """Active DAGs visible to the read credentials (one page)."""
        params = {"limit": min(max(int(limit), 1), _PAGE_SIZE), "offset": max(int(offset), 0), "only_active": "true"}
        return self._get_model(AirflowDagCollection, "/dags", params)

    def get_dag_details(self, dag_id: str) -> AirflowDagDetail:
        return self._get_model(AirflowDagDetail, f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/details")

    def get_dag_source(self, dag_id: str, *, file_token: str | None = None,
                       version_number: int | None = None) -> bytes:
        """The DAG's own file as Airflow serves it (SPEC Part H): v1 by its file token (the file now), v2 by DAG id
        and version number (the source stored for that version). Returns the content as UTF-8 bytes; the response is
        decoded strictly and refused when it is larger than a fixed cap. GET only, like every read here."""
        if self._config.api_version == "v2":
            if version_number is None or isinstance(version_number, bool) or version_number < 1:
                raise ValueError("a DAG version number is required on Airflow 3")
            path, params = f"/dagSources/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}", {"version_number": int(version_number)}
        else:
            if not file_token or not _FILE_TOKEN_RE.fullmatch(file_token):
                raise ValueError("invalid file_token")
            path, params = f"/dagSources/{file_token}", None
        raw = self._get(path, params).content
        if len(raw) > _MAX_SOURCE_RESPONSE_BYTES:
            raise AirflowResponseError(f"DAG source response for {path} is larger than the cap")
        try:
            payload = json.loads(raw.decode("utf-8", errors="strict"))
            content = payload.get("content") if isinstance(payload, dict) else None
            if not isinstance(content, str):
                raise ValueError("no content")
            return content.encode("utf-8", errors="strict")
        except (UnicodeError, ValueError) as exc:
            raise AirflowResponseError(f"DAG source response for {path} is not UTF-8 JSON with content "
                                       f"({type(exc).__name__})") from None  # the cause keeps body text

    def get_tasks(self, dag_id: str) -> list[AirflowTask]:
        return self._get_model(AirflowTaskCollection, f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/tasks").tasks

    def get_dag_run(self, dag_id: str, dag_run_id: str) -> AirflowDagRun:
        path = f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/dagRuns/{_seg(dag_run_id, RUN_ID_RE, 'dag_run_id')}"
        return self._get_model(AirflowDagRun, path)

    def list_dag_runs(self, dag_id: str, limit: int = 10, state: list[str] | None = None) -> list[AirflowDagRun]:
        params: dict[str, Any] = {"limit": limit, "order_by": "-start_date"}
        if state:
            params["state"] = state
        path = f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/dagRuns"
        return self._get_model(AirflowDagRunCollection, path, params).dag_runs

    def _paginate(self, path: str, params: dict[str, Any]) -> list[AirflowTaskInstance]:
        items: list[AirflowTaskInstance] = []
        for page in range(_MAX_PAGES):
            page_params = {**params, "limit": _PAGE_SIZE, "offset": page * _PAGE_SIZE}
            batch = self._get_model(AirflowTaskInstanceCollection, path, page_params)
            items.extend(batch.task_instances)
            if not batch.task_instances or len(items) >= batch.total_entries:
                return items
        raise AirflowResponseError(f"pagination exceeded {_MAX_PAGES} pages for {path}")

    def list_task_instances(self, dag_id: str, dag_run_id: str, state: list[str] | None = None) -> list[AirflowTaskInstance]:
        path = (f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/dagRuns/"
                f"{_seg(dag_run_id, RUN_ID_RE, 'dag_run_id')}/taskInstances")
        return self._paginate(path, {"state": state} if state else {})

    def get_task_instance(self, dag_id: str, dag_run_id: str, task_id: str, map_index: int | None = None) -> AirflowTaskInstance:
        path = (f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/dagRuns/{_seg(dag_run_id, RUN_ID_RE, 'dag_run_id')}"
                f"/taskInstances/{_seg(task_id, TASK_ID_RE, 'task_id')}")
        if map_index is not None and map_index >= 0:
            path += f"/{int(map_index)}"
        return self._get_model(AirflowTaskInstance, path)

    def list_mapped_task_instances(self, dag_id: str, dag_run_id: str, task_id: str) -> list[AirflowTaskInstance]:
        path = (f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/dagRuns/{_seg(dag_run_id, RUN_ID_RE, 'dag_run_id')}"
                f"/taskInstances/{_seg(task_id, TASK_ID_RE, 'task_id')}/listMapped")
        return self._paginate(path, {})

    def list_pool_task_instances(
        self, pool: str, *, state: list[str], start_date_gte: datetime, limit: int = 25
    ) -> list[AirflowTaskInstance]:
        """Task instances across all DAGs/runs in ``pool`` (the documented ``~`` wildcard)."""
        if not TASK_ID_RE.match(pool):
            raise ValueError(f"invalid pool: {pool!r}")
        params = {"pool": [pool], "state": state, "start_date_gte": _iso(start_date_gte),
                  "limit": limit, "offset": 0}
        return self._get_model(AirflowTaskInstanceCollection, "/dags/~/dagRuns/~/taskInstances", params).task_instances

    def list_failed_task_instances_since(self, start_date_gte: datetime) -> list[AirflowTaskInstance]:
        """Failed task instances across all DAGs and runs that started at or after a time (the documented ``~``
        wildcards; SPEC Z11.2). Paginated and capped like every list."""
        return self._paginate("/dags/~/dagRuns/~/taskInstances",
                              {"state": ["failed"], "start_date_gte": _iso(start_date_gte)})

    def list_task_runs_since(self, dag_id: str, task_id: str, start_date_gte: datetime,
                             limit: int = 25) -> list[AirflowTaskInstance]:
        """Instances of one task across every run of the DAG that started at or after a time (the documented
        ``~`` run wildcard). The list endpoint has no task filter, so it is applied here."""
        if not TASK_ID_RE.match(task_id):
            raise ValueError(f"invalid task_id: {task_id!r}")
        path = f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/dagRuns/~/taskInstances"
        found = self._paginate(path, {"start_date_gte": _iso(start_date_gte)})
        return [ti for ti in found if ti.task_id == task_id][:limit]

    def get_task_log(self, dag_id: str, dag_run_id: str, task_id: str, try_number: int,
                     map_index: int | None = None) -> LogText:
        if try_number < 0:
            raise ValueError("try_number must be >= 0")
        path = (f"/dags/{_seg(dag_id, PIPELINE_ID_RE, 'dag_id')}/dagRuns/{_seg(dag_run_id, RUN_ID_RE, 'dag_run_id')}"
                f"/taskInstances/{_seg(task_id, TASK_ID_RE, 'task_id')}/logs/{int(try_number)}")
        params: dict[str, Any] = {"full_content": "true"}
        if map_index is not None and map_index >= 0:
            params["map_index"] = int(map_index)
        if self._config.api_version == "v2":
            response = self._get(path, params, accept="application/json")
            try:
                raw = render_v2_log(response.json()).encode("utf-8")
            except (ValueError, TypeError, AttributeError) as exc:
                raise AirflowResponseError(f"log response for {path} is not the v2 JSON shape "
                                           f"({type(exc).__name__})") from None  # the cause keeps body text
        else:
            response = self._get(path, params, accept="text/plain")
            raw = response.content
        limit = self._config.max_log_bytes
        # Keep the tail: failures are reported at the end of a task log.
        clipped = raw[-limit:] if len(raw) > limit else raw
        return LogText(text=clipped.decode("utf-8", errors="replace"), truncated=len(raw) > limit,
                       original_bytes=len(raw))

    def close(self) -> None:
        self._http.close()

