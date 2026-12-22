"""Platform drivers for connections (SPEC Z3.2).

A connection names its platform. Everything a connection does that depends on the platform is behind one
PlatformDriver: checking read credentials (read-only), building the read adapter and the executor, and the
write-access check. Every rule that does not depend on the platform stays in the connection service (api.connections) and holds for every
driver unchanged (B4, B5): separate read and write identities, env: references only from the allow lists, credential
versions and keyed fingerprints bound to approvals, rotation and removal blocking unexecuted plans, and no fallback to
another connection.

A driver's write-access check must change nothing: a platform's own no-change preview, or a read-only check of the
platform's permission record for an onboarded pipeline. A platform that offers neither stays "not verified", so
nothing on such a connection can be approved (SPEC Z9, answer 4).

Drivers: Airflow, and Databricks Jobs (Phase 3: read adapter, runs/repair executor, write-access check from the
job's permission record). A driver for a new platform needs a read adapter, an executor (or none: healing is
NOT_APPLICABLE), contract tests against recorded responses, and a hero run against a sandbox (Z3.1).
"""

from abc import ABC, abstractmethod
from collections.abc import Callable
from datetime import datetime
from typing import Any

import httpx

from actions.airflow_actions import AirflowActionConfig, WriteAccessResult, build_airflow_executor, check_write_access
from actions.databricks_actions import build_databricks_executor
from actions.databricks_actions import check_write_access as check_databricks_write_access
from adapters.airflow.adapter import AirflowAdapter
from adapters.airflow.client import AirflowReadClient, AirflowReadConfig
from adapters.base.interfaces import PipelineAdapter, RemediationExecutor
from adapters.databricks.adapter import DatabricksJobsAdapter
from adapters.databricks.client import DatabricksReadClient
from api.read_check import run_read_check
from api.read_check_databricks import API_VERSION as DATABRICKS_API_VERSION
from api.read_check_databricks import run_databricks_read_check
from core.models.guided import AirflowConnectionView


class UnknownPlatformError(ValueError):
    """A connection names a platform this build has no driver for. The message lists the supported ones."""


class PlatformDriver(ABC):
    name: str
    label: str
    api_versions: tuple[str, ...]
    # Read-only endpoints the read client may call with POST (Z3.2). Empty: the read client sends only GET.
    read_only_posts: frozenset[str] = frozenset()

    @abstractmethod
    def read_check(self, http: httpx.Client, base_url: str, api_version: str | None, *, request_timeout: float,
                   deadline: float, monotonic: Callable[[], float], set_timeouts: bool, detect: bool,
                   password_auth: bool) -> dict[str, Any]:
        """Check the read credentials with read-only requests (B4). Never raises for the platform's answers; the
        result carries a fixed reason only, never a credential or the platform's text."""

    @abstractmethod
    def build_adapter(self, view: AirflowConnectionView, http: httpx.Client, *, demo: bool, max_log_bytes: int,
                      max_evidence_bytes: int, clock: Callable[[], datetime]) -> PipelineAdapter:
        """The connection's read adapter over the guarded read client."""

    @abstractmethod
    def build_executor(self, view: AirflowConnectionView, http: httpx.Client) -> RemediationExecutor | None:
        """The connection's executor over the write client (credentials resolved per request), or None when the
        platform cannot heal (NOT_APPLICABLE)."""

    @abstractmethod
    def write_check(self, view: AirflowConnectionView, adapter: PipelineAdapter, http: httpx.Client,
                    pipeline_id: str, task_ids: list[str]) -> WriteAccessResult:
        """LIVE only (the caller checks the mode): a check that changes nothing, as the write identity, for one
        pipeline onboarded from this connection."""

    def describe(self) -> dict[str, Any]:
        return {"platform": self.name, "label": self.label, "api_versions": list(self.api_versions)}


class AirflowDriver(PlatformDriver):
    name = "airflow"
    label = "Apache Airflow"
    api_versions = ("v1", "v2")  # v1: Airflow 2.x (basic auth or token); v2: Airflow 3.x (token only)

    def read_check(self, http: httpx.Client, base_url: str, api_version: str | None, *, request_timeout: float,
                   deadline: float, monotonic: Callable[[], float], set_timeouts: bool, detect: bool,
                   password_auth: bool) -> dict[str, Any]:
        return run_read_check(http, base_url, api_version, request_timeout=request_timeout, deadline=deadline,
                              monotonic=monotonic, set_timeouts=set_timeouts, detect=detect,
                              password_auth=password_auth)

    def build_adapter(self, view: AirflowConnectionView, http: httpx.Client, *, demo: bool, max_log_bytes: int,
                      max_evidence_bytes: int, clock: Callable[[], datetime]) -> PipelineAdapter:
        config = AirflowReadConfig(base_url=view.base_url, api_version=view.api_version, max_log_bytes=max_log_bytes)
        return AirflowAdapter(AirflowReadClient(config, http=http), demo=demo, max_log_bytes=max_evidence_bytes,
                              clock=clock)

    def build_executor(self, view: AirflowConnectionView, http: httpx.Client) -> RemediationExecutor | None:
        return build_airflow_executor(AirflowActionConfig(base_url=view.base_url, api_version=view.api_version),
                                      http=http)

    def write_check(self, view: AirflowConnectionView, adapter: PipelineAdapter, http: httpx.Client,
                    pipeline_id: str, task_ids: list[str]) -> WriteAccessResult:
        """One clearTaskInstances preview (dry_run=true, fixed in code) for the latest DAG run (B4)."""
        if not isinstance(adapter, AirflowAdapter):
            return WriteAccessResult(status="not_verified", dag_id=pipeline_id, detail="not an Airflow connection")
        runs = adapter.read_client.list_dag_runs(pipeline_id, limit=1)
        if not runs:
            return WriteAccessResult(status="not_verified", dag_id=pipeline_id,
                                     detail=f"{pipeline_id} has no DAG run to preview yet")
        return check_write_access(AirflowActionConfig(base_url=view.base_url, api_version=view.api_version), http,
                                  pipeline_id, runs[0].dag_run_id, task_ids)


class DatabricksDriver(PlatformDriver):
    """Databricks Jobs (SPEC Z3.3, Phase 3). Reads through the Jobs API 2.2 with GET only (no read-only POST is
    needed); heals by repairing the failed job run in place (actions.databricks_actions). The base URL is the
    workspace URL; credentials are personal access tokens (bearer)."""

    name = "databricks"
    label = "Databricks Jobs"
    api_versions = (DATABRICKS_API_VERSION,)

    def read_check(self, http: httpx.Client, base_url: str, api_version: str | None, *, request_timeout: float,
                   deadline: float, monotonic: Callable[[], float], set_timeouts: bool, detect: bool,
                   password_auth: bool) -> dict[str, Any]:
        return run_databricks_read_check(http, request_timeout=request_timeout, deadline=deadline,
                                         monotonic=monotonic, set_timeouts=set_timeouts)

    def build_adapter(self, view: AirflowConnectionView, http: httpx.Client, *, demo: bool, max_log_bytes: int,
                      max_evidence_bytes: int, clock: Callable[[], datetime]) -> PipelineAdapter:
        return DatabricksJobsAdapter(DatabricksReadClient(http), demo=demo, max_log_bytes=max_evidence_bytes,
                                     clock=clock)

    def build_executor(self, view: AirflowConnectionView, http: httpx.Client) -> RemediationExecutor | None:
        return build_databricks_executor(http)

    def write_check(self, view: AirflowConnectionView, adapter: PipelineAdapter, http: httpx.Client,
                    pipeline_id: str, task_ids: list[str]) -> WriteAccessResult:
        """Read-only: the write identity's permission on the onboarded job (Z3.2; Databricks has no repair
        preview)."""
        return check_databricks_write_access(http, pipeline_id)


DRIVERS: dict[str, PlatformDriver] = {d.name: d for d in (AirflowDriver(), DatabricksDriver())}


def driver_for(platform: str) -> PlatformDriver:
    try:
        return DRIVERS[platform]
    except KeyError:
        raise UnknownPlatformError(f"platform {platform!r} is not supported (supported: {', '.join(sorted(DRIVERS))})"
                                   ) from None


def platforms() -> list[dict[str, Any]]:
    return [DRIVERS[name].describe() for name in sorted(DRIVERS)]
