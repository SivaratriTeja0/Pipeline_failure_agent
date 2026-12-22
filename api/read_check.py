"""The read-credential check run by Connect a platform, read-credential replacement and Test (new-user improvements).

GET only, through the guarded read client (SPEC B4, I9): the version, the health, then one DAG listed, because
Airflow 2 answers /health and /version without authentication. Each request has CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS
(default 5) and the whole check CONNECT_CHECK_DEADLINE_SECONDS (default 12); a later request gets only the time left.

Every outcome is one of the fixed reasons below. Nothing from the exception, the response or the request (URL,
credentials, names) is ever put in a reason, so nothing a caller or Airflow supplied is echoed back.
"""

import re
import threading
from collections import defaultdict, deque
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any, Literal
from urllib.parse import urlsplit

import httpx

from adapters.airflow.client import (AirflowAuthError, AirflowNotFoundError, AirflowReadClient, AirflowReadConfig,
                                     AirflowResponseError, AirflowUnavailableError)
from adapters.airflow.safe_http import BlockedDestinationError
from adapters.base.interfaces import AdapterError
from security.url_safety import UnsafeUrlError

Status = Literal["verified", "warning", "refused", "not_checked"]

REASONS: dict[str, str] = {
    "verified": "Airflow answered and the read account can read DAGs",
    "no_dags": "Airflow accepted the credentials, but the account sees no DAGs: check its DAG access in Airflow",
    "rejected": "Airflow did not accept these credentials (401): check the username and password, or the token",
    # Airflow 3's REST API accepts only a token: a correct username and password still get 401 (Stage 1, 2026-11-09)
    "rejected_v2_password": ("Airflow 3 accepts only a token on its REST API, so a username and password get 401: get "
                             "a token from Airflow's /auth/token with this account and connect with Token"),
    # Airflow 2's DAG listing needs read access to DAGs (FAB permission "can read on DAGs"). On Airflow 3 the
    # permission depends on the configured auth manager, so it is not named there.
    "forbidden_dags_v1": ('the account may not read DAGs (403): on Airflow 2 it needs the "can read on DAGs" '
                          "permission, which the Viewer role has"),
    "forbidden_dags": "the account may not read DAGs (403)",
    "forbidden": "Airflow refused this account (403)",
    "not_found": "no Airflow REST API was found at this URL for this API version: check the URL",
    "unreachable": "Airflow could not be reached",
    "timeout": "Airflow did not answer in time",
    "redirect": "Airflow answered with a redirect, which is never followed: check the URL",
    "blocked": "the address is not allowed by the URL-safety rules",
    "server_error": "Airflow answered with an error",
    "bad_response": "Airflow's answer was not understood",
    "error": "the check could not be completed",
    # Airflow 2 or 3 detection (Connect only): the save is refused and a version must be chosen
    "version_unknown": "could not tell whether this is Airflow 2 or Airflow 3: choose one and connect again",
    "version_mismatch": ("this Airflow answered as Airflow {major}, not the version chosen: leave the version to be "
                         "detected"),
}
REFUSED = {"rejected", "rejected_v2_password", "forbidden_dags_v1", "forbidden_dags", "forbidden", "version_unknown", "version_mismatch"}
API_MAJOR = {"v2": 3, "v1": 2}  # REST API v2 is Airflow 3; v1 is Airflow 2
LIMIT_TEXT = {
    "rate_limited_principal": "too many connection checks from you; try again in a few minutes",
    "rate_limited_connection": "this connection was tested too often in the last hour; try again later",
    "rate_limited_server": "too many connection checks on this server in the last hour; try again later",
    "rate_limited_host": "too many checks against this Airflow address in the last hour; try again later",
}
_VERSION = re.compile(r"\d{1,3}\.\d{1,4}(\.\d{1,6})?([.+-][0-9A-Za-z.+-]{1,32})?")
_SCHEDULER = {"healthy", "unhealthy"}


def result(reason: str, *, version: str | None = None, scheduler: str | None = None,
           api_version: str | None = None, source: str | None = None, major: int | None = None) -> dict[str, Any]:
    status: Status = ("verified" if reason == "verified" else "warning" if reason == "no_dags"
                      else "refused" if reason in REFUSED else "not_checked")
    detail = REASONS[reason].format(major=major) if reason == "version_mismatch" else REASONS[reason]
    return {"ok": status in ("verified", "warning"), "status": status, "reason": reason, "detail": detail,
            # shown only when it looks like a version or a known scheduler state: Airflow's text is never echoed
            "airflow_version": version if version and _VERSION.fullmatch(version) else None,
            "scheduler": scheduler if scheduler in _SCHEDULER else None,
            "api_version": api_version, "api_version_source": source}


def _detect(http: httpx.Client, left: Callable[[], float], request_timeout: float,
            set_timeouts: bool) -> tuple[str | None, str | None, str | None]:
    """(API version, the version Airflow reported, None) when detected, else (None, None, why). GET /api/v2/version,
    then /api/v1/version: a 200 whose version has the API's major version, or a 401/403 (the API exists and wants
    credentials), identifies it; anything else is inconclusive. A network failure stops detection at once."""
    for api_version, major in API_MAJOR.items():
        remaining = left()
        if remaining <= 0:
            return None, None, "timeout"
        if set_timeouts:
            http.timeout = httpx.Timeout(min(request_timeout, remaining))
        try:
            response = http.get(f"/api/{api_version}/version")
        except httpx.TimeoutException:
            return None, None, "timeout"
        except httpx.TransportError:
            return None, None, "unreachable"
        except (BlockedDestinationError, UnsafeUrlError):
            return None, None, "blocked"
        except Exception:  # noqa: BLE001 - a fixed reason; nothing from the exception is kept
            return None, None, "error"
        if response.status_code in (401, 403):
            return api_version, None, None
        if response.status_code == 200:
            try:
                reported = response.json().get("version")
            except (ValueError, AttributeError):
                reported = None
            if isinstance(reported, str) and _VERSION.fullmatch(reported) and int(reported.split(".")[0]) == major:
                return api_version, reported, None
    return None, None, "inconclusive"


def _reason(exc: Exception, step: str, api_version: str) -> str:
    if isinstance(exc, AirflowAuthError):
        if exc.status == 401:
            return "rejected"
        if step == "dags":
            return "forbidden_dags_v1" if api_version == "v1" else "forbidden_dags"
        return "forbidden"
    if isinstance(exc, AirflowNotFoundError):
        return "not_found"
    if isinstance(exc, AirflowUnavailableError):
        cause = exc.__cause__
        if isinstance(cause, httpx.TimeoutException):
            return "timeout"
        return "unreachable" if isinstance(cause, httpx.TransportError) else "server_error"
    if isinstance(exc, AirflowResponseError):
        return "redirect" if exc.status is not None and 300 <= exc.status < 400 else "bad_response"
    if isinstance(exc, (BlockedDestinationError, UnsafeUrlError)):
        return "blocked"
    if isinstance(exc, AdapterError):
        return "bad_response"
    return "error"


def plain_read_failure(exc: Exception, step: str, api_version: str) -> str:
    """A fixed, plain reason for a failed read through a connection (never the exception's text)."""
    return REASONS[_reason(exc, step, api_version)]


def run_read_check(http: httpx.Client, base_url: str, api_version: str | None, *, request_timeout: float,
                   deadline: float, monotonic: Callable[[], float], set_timeouts: bool = True,
                   detect: bool = False, password_auth: bool = False) -> dict[str, Any]:
    """With ``detect`` (Connect), Airflow 2 or 3 is detected first (_detect); a chosen ``api_version`` is used only
    when detection fails, and refused when it contradicts it. Then the version (unless detection already read it),
    the health and one DAG listed, each within its timeout and all within the deadline. Never raises for Airflow's
    answers. ``password_auth`` says only whether the credentials are a username and password (never their values):
    on Airflow 3 a 401 then means a token is needed."""
    start = monotonic()

    def left() -> float:
        return deadline - (monotonic() - start)

    known: str | None = None
    source = "saved"
    if detect:
        detected, known, why = _detect(http, left, request_timeout, set_timeouts)
        if detected is None:
            if api_version is None:
                return result("version_unknown")
            source = "chosen"
        elif api_version is not None and api_version != detected:
            return result("version_mismatch", major=API_MAJOR[detected])
        else:
            api_version, source = detected, "detected"
    assert api_version is not None
    found = {"api_version": api_version, "source": source}
    client = AirflowReadClient(AirflowReadConfig(base_url=base_url, api_version=api_version), http=http)
    answers: dict[str, Any] = {}
    steps: list[tuple[str, Callable[[], Any]]] = [("health", client.health),
                                                  ("dags", lambda: client.list_dags(limit=1))]
    if known is None:
        steps.insert(0, ("version", client.version))
    for step, call in steps:
        remaining = left()
        if remaining <= 0:
            return result("timeout", **found)
        if set_timeouts:  # the in-process FAKE AIRFLOW client is shared and never times out: left alone
            http.timeout = httpx.Timeout(min(request_timeout, remaining))
        try:
            answers[step] = call()
        except Exception as exc:  # noqa: BLE001 - every failure becomes one fixed reason; nothing is re-raised
            reason = _reason(exc, step, api_version)
            if reason == "rejected" and api_version == "v2" and password_auth:
                reason = "rejected_v2_password"
            return result(reason, **found)
    health = answers["health"]
    scheduler = health.scheduler.status if health.scheduler else None
    version = known if known is not None else answers["version"].version
    if not answers["dags"].dags and answers["dags"].total_entries == 0:
        return result("no_dags", version=version, scheduler=scheduler, **found)
    return result("verified", version=version, scheduler=scheduler, **found)


class CheckLimiter:
    """The limits on checks, on the server's clock: per principal per 10 minutes (Connect, read replacement and
    Test), per connection per hour (Test only), per target host and port per hour across everyone, and per server
    per hour. A check is counted only when every limit allows it, so a refused one uses up nothing."""

    def __init__(self, *, per_principal: int, per_connection: int, per_host: int, per_server: int,
                 clock: Callable[[], datetime]) -> None:
        self._limits = {"principal": (per_principal, timedelta(minutes=10)),
                        "connection": (per_connection, timedelta(hours=1)),
                        "host": (per_host, timedelta(hours=1)),
                        "server": (per_server, timedelta(hours=1))}
        self._clock = clock
        self._hits: dict[tuple[str, str], deque[datetime]] = defaultdict(deque)
        self._lock = threading.Lock()

    def refusal(self, principal_id: str, *, test_of: str | None, host: str) -> str | None:
        """None, and the check is counted; or the reason code it is refused with, and nothing is counted. ``host``
        is the target's normalised host and port (host_key)."""
        now = self._clock()
        keys = ([("principal", principal_id), ("host", host), ("server", "*")]
                + ([("connection", test_of)] if test_of else []))
        with self._lock:
            for kind, key in keys:
                hits = self._hits[(kind, key)]
                while hits and now - hits[0] >= self._limits[kind][1]:
                    hits.popleft()
            for kind, key in (("principal", principal_id), ("connection", test_of), ("host", host), ("server", "*")):
                if key is None:
                    continue
                if len(self._hits[(kind, key)]) >= self._limits[kind][0]:
                    return f"rate_limited_{kind}"
            for kind, key in keys:
                self._hits[(kind, key)].append(now)
            return None


def host_key(base_url: str) -> str:
    """The target a check counts against: the URL's host (lower case, no trailing dot) and port (the scheme's
    default when none is given). Only a counter key: never logged, audited or returned."""
    parts = urlsplit(base_url.strip())
    try:
        port = parts.port or (443 if parts.scheme.lower() == "https" else 80)
    except ValueError:
        port = 0
    return f"{(parts.hostname or '').rstrip('.').lower()}:{port}"
