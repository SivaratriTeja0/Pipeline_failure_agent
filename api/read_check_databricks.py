"""The read-credential check for a Databricks connection (Connect a platform, read replacement, Test; SPEC B4, Z3.2).

GET only, through the guarded read client: one job listed (GET /api/2.2/jobs/list?limit=1). Unlike Airflow's /version
and /health, that request needs a valid token, so it alone proves the account. The request has
CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS and the whole check CONNECT_CHECK_DEADLINE_SECONDS, as for Airflow.

Every outcome is one of the fixed reasons below; nothing from the exception, the response or the request is echoed.
The result has the same shape as Airflow's (api.read_check.result), so the connection service treats both alike.
"""

from collections.abc import Callable
from typing import Any

import httpx

from adapters.airflow.safe_http import BlockedDestinationError
from adapters.base.interfaces import AdapterError
from adapters.databricks.client import (DatabricksAuthError, DatabricksNotFoundError, DatabricksReadClient,
                                        DatabricksResponseError, DatabricksUnavailableError)
from security.url_safety import UnsafeUrlError

API_VERSION = "2.2"
REASONS: dict[str, str] = {
    "verified": "Databricks answered and the read identity can list jobs",
    "no_dags": ("Databricks accepted the token, but the identity sees no jobs: give it CAN VIEW on the jobs to "
                "onboard"),
    "rejected": "Databricks did not accept this token (401): check the personal access token",
    "forbidden": "Databricks refused this identity (403): it may not list jobs",
    "not_found": "no Databricks Jobs API was found at this URL: use the workspace URL (https://<workspace host>)",
    "unreachable": "Databricks could not be reached",
    "timeout": "Databricks did not answer in time",
    "redirect": "Databricks answered with a redirect, which is never followed: check the URL",
    "blocked": "the address is not allowed by the URL-safety rules",
    "server_error": "Databricks answered with an error",
    "bad_response": "Databricks' answer was not understood",
    "error": "the check could not be completed",
}
REFUSED = {"rejected", "forbidden"}


def result(reason: str) -> dict[str, Any]:
    status = ("verified" if reason == "verified" else "warning" if reason == "no_dags"
              else "refused" if reason in REFUSED else "not_checked")
    return {"ok": status in ("verified", "warning"), "status": status, "reason": reason, "detail": REASONS[reason],
            "airflow_version": None, "scheduler": None, "api_version": API_VERSION, "api_version_source": "fixed"}


def reason_for(exc: Exception) -> str:
    if isinstance(exc, DatabricksAuthError):
        return "rejected" if exc.status == 401 else "forbidden"
    if isinstance(exc, DatabricksNotFoundError):
        return "not_found"
    if isinstance(exc, DatabricksUnavailableError):
        cause = exc.__cause__
        if isinstance(cause, httpx.TimeoutException):
            return "timeout"
        return "unreachable" if isinstance(cause, httpx.TransportError) else "server_error"
    if isinstance(exc, DatabricksResponseError):
        return "redirect" if exc.status is not None and 300 <= exc.status < 400 else "bad_response"
    if isinstance(exc, (BlockedDestinationError, UnsafeUrlError)):
        return "blocked"
    if isinstance(exc, AdapterError):
        return "bad_response"
    return "error"


def run_databricks_read_check(http: httpx.Client, *, request_timeout: float, deadline: float,
                              monotonic: Callable[[], float], set_timeouts: bool = True) -> dict[str, Any]:
    start = monotonic()
    remaining = deadline - (monotonic() - start)
    if remaining <= 0:
        return result("timeout")
    if set_timeouts:
        http.timeout = httpx.Timeout(min(request_timeout, remaining))
    try:
        page = DatabricksReadClient(http).list_jobs_page(limit=1)
    except Exception as exc:  # noqa: BLE001 - every failure becomes one fixed reason; nothing is re-raised
        return result(reason_for(exc))
    return result("verified" if page.jobs else "no_dags")
