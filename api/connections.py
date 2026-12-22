"""Connected Airflows (Phase 7, X1/X2): stored connections and their runtime wiring.

Each connection gets its own GET-only read client and AirflowAdapter, built on an SSRF-guarded HTTP client
(``adapters.airflow.safe_http``), and its own HealingOrchestrator sharing the one store, audit log and
approval service. An executor (the only mutating client, built in actions/) exists for a connection only
after a HUMAN ADMIN stored separate write credentials; connecting read access never enables healing.

Credentials are sealed by ``security.secret_store`` and unsealed only here: the read client when it is built, the
write client at each request (so replaced credentials are used for the next request without a restart). They never
appear in responses, audit payloads, logs, notifications or LLM prompts.

Customer-owned write access (SPEC A8, B4, B5): every replacement or removal of a connection's credentials gives it a
new credential version and BLOCKS every unexecuted plan of its pipelines. The write-access check (LIVE only, one
dry-run preview as the write user) is rate-limited per connection, audited on every attempt, and recorded with the
credential version, a keyed fingerprint of the resolved values, the mode and the time. ``ConnectionWriteAccess`` is
what approval, policy, the live re-check and the pre-dispatch check use (actions/write_access.py).

DEMO MODE: the base URL ``http://fake-airflow`` maps to the in-process FAKE AIRFLOW (DEMO), labeled.
"""

import secrets as _secrets
import threading
import time
from collections import defaultdict, deque
from collections.abc import Callable, Generator
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

import httpx

from actions.airflow_actions import WriteAccessResult
from adapters.airflow.safe_http import build_guarded_client, client_auth
from adapters.base.interfaces import AdapterError, PipelineAdapter, RemediationExecutor
from actions.lifecycle import Lifecycle
from actions.store import StoreError, revalidated
from actions.write_access import (
    NO_WRITE_ACCESS,
    NOT_VERIFIED,
    CredentialBinding,
    WriteAccessView,
    WriteCheckRecord,
    write_access_status,
)
from api.orchestrator import HealingOrchestrator
from api.plain_errors import operator_hint, url_refusal
from api.platforms import DRIVERS, PlatformDriver, UnknownPlatformError, driver_for
from api.read_check import LIMIT_TEXT, CheckLimiter, host_key, plain_read_failure, result as check_result
from core.evidence.integrity import IntegrityStatus, check_integrity, recorded_digests
from core.logging_setup import get_logger
from core.models.auth import Principal
from core.models.enums import ApprovalStatus, AuditEventType, ExecutionMode, ExecutionStatus, IncidentState
from core.models.guided import AirflowConnectionView
from core.onboarding import answer_defaults, answers_from_policy
from core.remediation.outcome import ended_by_dry_run_only
from database.repository import ConnectionRepository, StoredConnection
from security.credential_refs import CredentialPurpose
from security.secret_store import SecretStore, SecretStoreError
from security.url_safety import Resolver, UnsafeUrlError, UrlPolicy, check_base_url, check_web_url, system_resolver

if TYPE_CHECKING:
    from api.container import AppContainer

_log = get_logger(__name__)
READ, WRITE = CredentialPurpose.READ, CredentialPurpose.WRITE
FAKE_BASE_URL = "http://fake-airflow"
# Connect a platform's DAG list: at most this many DAGs are listed, and the list and each DAG's tasks are reused for
# this long (per connection and credential version, on the server clock) before Airflow is read again
DAG_LIST_CAP = 1000
DAG_CACHE_TTL = timedelta(seconds=60)
SUPPORTED_VERSIONS = DRIVERS["airflow"].api_versions  # v1: Airflow 2.x (basic auth or token); v2: Airflow 3.x


def task_defaults(reg: Any, operators: dict[str, str | None]) -> list[dict[str, Any]]:
    """SPEC Z11.3: what the import form shows per task. A saved answer always wins; a suggestion from the fixed
    operator table fills only a field whose saved answer is "Don't know". A task whose saved policy the four
    questions cannot express (set on Register Pipeline) gets no suggestion and is marked custom."""
    out = []
    for task_id, operator in operators.items():
        policy = reg.task_policies.get(task_id) if reg is not None else None
        saved = answers_from_policy(policy) if policy is not None else None
        if policy is not None and saved is None:
            out.append({"task_id": task_id, "operator": operator, "answers": None, "suggested": [], "reason": None,
                        "custom_policy": True})
            continue
        answers, fields, reason = answer_defaults(saved, operator)
        out.append({"task_id": task_id, "operator": operator, "answers": answers, "suggested": fields,
                    "reason": reason, "custom_policy": False})
    return out


class ConnectionRequestError(ValueError):
    """A connection request was refused (bad URL, credentials, unknown id). Message is safe to show."""

    def __init__(self, message: str, status: int = 422, reason: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.reason = reason  # a fixed code a client may act on (e.g. version_unknown: ask for Airflow 2 or 3)


class RateLimiter:
    """Sliding-window limit per key (in-process)."""

    def __init__(self, limit: int, window_seconds: float) -> None:
        self._limit, self._window = limit, window_seconds
        self._hits: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        with self._lock:
            hits = self._hits[key]
            while hits and now - hits[0] > self._window:
                hits.popleft()
            if len(hits) >= self._limit:
                return False
            hits.append(now)
            return True


class ClockRateLimiter:
    """Sliding-window limit per key on the server's clock (so an injected clock moves the window in tests)."""

    def __init__(self, limit: int, window: timedelta, clock: Callable[[], datetime]) -> None:
        self._limit, self._window, self._clock = limit, window, clock
        self._hits: dict[str, deque[datetime]] = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, key: str) -> bool:
        now = self._clock()
        with self._lock:
            hits = self._hits[key]
            while hits and now - hits[0] >= self._window:
                hits.popleft()
            if len(hits) >= self._limit:
                return False
            hits.append(now)
            return True


class _ResolvingAuth(httpx.Auth):
    """Write-client auth that resolves the connection's stored write credentials at each request (SPEC B4: replaced
    credentials are used for the next request without a restart). Raises before sending if they cannot be used."""

    def __init__(self, resolve: Callable[[], dict[str, str | None]]) -> None:
        self._resolve = resolve

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        creds = self._resolve()
        auth, headers = client_auth(creds.get("username"), creds.get("password"), creds.get("token"))
        request.headers.update(headers)
        if auth is not None:
            yield from auth.auth_flow(request)
        else:
            yield request


class ConnectionWriteAccess:
    """One connection's write access as approval, policy, the live re-check and the pre-dispatch check see it
    (actions/write_access.py). Never returns or logs a credential or the fingerprint outside the binding."""

    def __init__(self, manager: "ConnectionManager", connection_id: str) -> None:
        self._manager = manager
        self.connection_id = connection_id

    def inspect(self, *, probe: bool) -> WriteAccessView:
        m = self._manager
        stored = m.repo.get(self.connection_id)
        if stored is None:
            return WriteAccessView(problems=[f"connection {self.connection_id} no longer exists"])
        if not stored.write_secret:
            return WriteAccessView(problems=[NO_WRITE_ACCESS])
        state = m.repo.credential_state(self.connection_id)
        try:
            write = m.secrets.unseal(stored.write_secret, WRITE)
            fingerprint = m.secrets.fingerprint(write)
        except SecretStoreError as exc:
            return WriteAccessView(problems=[f"write credentials cannot be used: {operator_hint(exc)}"])
        binding = CredentialBinding(connection_id=self.connection_id, credential_version=state.credential_version,
                                    fingerprint=fingerprint)
        status, detail = m.write_status(state, fingerprint)
        problems = [] if status == "verified" else [f"{NOT_VERIFIED} ({detail})"]
        if probe:
            try:
                m.runtime(self.connection_id).adapter.read_client.version()  # one GET, as the read account
            except Exception as exc:  # noqa: BLE001 - only the type: a message could carry a URL or value
                problems.append(f"Airflow unreachable or unreadable ({type(exc).__name__})")
        return WriteAccessView(binding=binding, problems=problems)

    def credentials_rejected(self, status: int) -> None:
        self._manager.credentials_rejected(self.connection_id, status)


class ConnectionRuntime:
    def __init__(self, view: AirflowConnectionView, adapter: PipelineAdapter, backend: RemediationExecutor | None,
                 orchestrator: HealingOrchestrator) -> None:
        self.view, self.adapter, self.backend, self.orchestrator = view, adapter, backend, orchestrator


class ConnectionManager:
    def __init__(self, container: "AppContainer", *, resolver: Resolver | None = None,
                 transport: httpx.BaseTransport | None = None) -> None:
        self._c = container
        env = container.env
        self.repo = ConnectionRepository(container.db)
        self.secrets = SecretStore(env.get("SECRETS_ENCRYPTION_KEY") or None, env, container.credential_refs)
        self.policy = UrlPolicy.from_env(env.get("AIRFLOW_ALLOWED_HOSTS"), container.settings.demo_mode)
        self._resolver = resolver or system_resolver
        self._transport = transport  # tests inject a transport; production uses httpx's own
        self._runtimes: dict[str, ConnectionRuntime] = {}
        self.failed_runs_limiter = RateLimiter(limit=int(env.get("FAILED_RUNS_PER_MINUTE") or 12), window_seconds=60)
        # SPEC B4: write-access checks per connection per hour (LIVE), on the server's clock
        self.write_check_limiter = ClockRateLimiter(container.settings.write_checks_per_hour, timedelta(hours=1),
                                                    container.clock)
        s = container.settings  # the read-credential check (Connect, read replacement, Test)
        self.check_limiter = CheckLimiter(per_principal=s.connect_checks_per_principal_per_10_minutes,
                                          per_connection=s.connection_tests_per_connection_per_hour,
                                          per_host=s.connect_checks_per_host_per_hour,
                                          per_server=s.connect_checks_per_hour, clock=container.clock)
        self._monotonic: Callable[[], float] = time.monotonic  # the check's deadline; tests inject a clock
        # (connection, credential version, "*" for the DAG list or a dag_id for its tasks) -> (read at, value)
        self._dag_cache: dict[tuple[str, int, str], tuple[datetime, Any]] = {}
        self._dag_cache_lock = threading.Lock()

    # ------------------------------------------------------------------ helpers

    def _is_fake(self, base_url: str, platform: str = "airflow") -> bool:
        """FAKE AIRFLOW (DEMO): only for an Airflow connection, only in DEMO_MODE."""
        return (platform == "airflow" and base_url.rstrip("/") == FAKE_BASE_URL and self._c.settings.demo_mode
                and self._c.fake_read_http is not None)

    def _validate_url(self, base_url: str, platform: str = "airflow") -> None:
        if self._is_fake(base_url, platform):
            return
        try:
            check_base_url(base_url, self.policy, self._resolver)
        except UnsafeUrlError as exc:
            text, reason = url_refusal(exc)  # plain, and never the host that was typed
            raise ConnectionRequestError(text, reason=reason) from exc

    def _platform_http(self, base_url: str, creds: dict[str, str | None], *, write: bool,
                       platform: str) -> httpx.Client:
        """SPEC Z3.2: FAKE AIRFLOW (DEMO) serves Airflow connections only; any other platform at the demo address is
        refused rather than mapped to it. Everything else is _http's."""
        if platform != "airflow" and base_url.rstrip("/") == FAKE_BASE_URL:
            raise ConnectionRequestError("FAKE AIRFLOW (DEMO) serves Airflow connections only")
        return self._http(base_url, creds, write=write)

    def _http(self, base_url: str, creds: dict[str, str | None], *, write: bool) -> httpx.Client:
        if self._is_fake(base_url):
            fake = self._c.fake_write_http if write else self._c.fake_read_http
            assert fake is not None
            return fake
        target = check_base_url(base_url, self.policy, self._resolver)
        auth, headers = client_auth(creds.get("username"), creds.get("password"), creds.get("token"))
        return build_guarded_client(target, self.policy, auth=auth, headers=headers, resolver=self._resolver,
                                    inner=self._transport)

    def _write_http(self, connection_id: str, base_url: str, platform: str = "airflow") -> httpx.Client:
        """The write client: credentials resolved from the store at each request, never cached in the client."""
        if self._is_fake(base_url, platform):
            assert self._c.fake_write_http is not None
            return self._c.fake_write_http
        target = check_base_url(base_url, self.policy, self._resolver)
        return build_guarded_client(target, self.policy, auth=_ResolvingAuth(lambda: self._resolve_write(connection_id)),
                                    headers={}, resolver=self._resolver, inner=self._transport)

    def _resolve_write(self, connection_id: str) -> dict[str, str | None]:
        stored = self._stored(connection_id)
        if not stored.write_secret:
            raise SecretStoreError("no write access saved for this connection")
        return self.secrets.unseal(stored.write_secret, WRITE)

    def _stored(self, connection_id: str) -> StoredConnection:
        stored = self.repo.get(connection_id)
        if stored is None:
            raise ConnectionRequestError(f"unknown connection {connection_id}", status=404)
        return stored

    # ------------------------------------------------------------------ create / list / test

    @staticmethod
    def _web_url(web_url: str | None) -> str | None:
        if web_url is None or not web_url.strip():
            return None
        try:
            return check_web_url(web_url)
        except UnsafeUrlError as exc:
            raise ConnectionRequestError(f"web address refused: {exc}") from exc

    def create(self, *, name: str, base_url: str, api_version: str | None, environment: str,
               credentials: dict[str, str | None], principal: Principal, web_url: str | None = None,
               platform: str = "airflow") -> tuple[AirflowConnectionView, dict[str, Any]]:
        """Saved only after the read credentials are checked (read_check): refused by Airflow (401/403) means
        nothing is saved; an Airflow that cannot be reached is saved, with the reason. Every attempt is audited
        (CONNECTION_CHECKED) and counted against the check limits."""
        try:
            try:
                driver = driver_for(platform)  # SPEC Z3.2
            except UnknownPlatformError as exc:
                raise ConnectionRequestError(str(exc)) from exc
            if api_version is not None and api_version not in driver.api_versions:
                raise ConnectionRequestError(f"API version {api_version!r} is not supported (supported: "
                                             f"{driver.api_versions})")
            base_url = base_url.strip().rstrip("/")
            self._validate_url(base_url, platform)
            web_url = self._web_url(web_url)
            if not (credentials.get("token") or (credentials.get("username") and credentials.get("password"))):
                raise ConnectionRequestError("read credentials are required: username and password, or a token")
        except ConnectionRequestError:
            self._audit_read_check(principal, "connect", None, "refused", "invalid_request")
            raise
        self._limit(principal, "connect", None, base_url)
        try:
            sealed = self.secrets.seal(credentials, READ)
            resolved = self.secrets.unseal(sealed, READ)
        except SecretStoreError as exc:
            self._audit_read_check(principal, "connect", None, "refused", "credentials_unusable")
            raise ConnectionRequestError(operator_hint(exc)) from exc  # SPEC B4: names the variable, never its value
        # Airflow 2 or 3 is detected by the check; a chosen version is used only when detection fails
        check = self.read_check(base_url, api_version, resolved, detect=True, platform=platform)
        if check["status"] == "refused":
            self._audit_read_check(principal, "connect", None, "refused", check["reason"])
            reason = check["reason"] if check["reason"] in ("version_unknown", "version_mismatch") else None
            raise ConnectionRequestError(f"{check['detail']}. Nothing was saved.", reason=reason)
        api_version = check["api_version"]
        kind = SecretStore.describe(sealed)
        view = AirflowConnectionView(
            connection_id="conn-" + _secrets.token_hex(6), platform=platform, name=name.strip()[:128],
            base_url=base_url,
            api_version=api_version, environment=environment.strip()[:64],
            read_auth="env_reference" if kind == "env_reference" else SecretStore.auth_kind(credentials),
            created_by=principal.principal_id, created_at=self._c.clock(), demo=self._is_fake(base_url, platform),
            web_url=web_url)
        self.repo.save(view, sealed)
        self._c.audit.record(incident_id=f"connection:{view.connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.AIRFLOW_CONNECTED,
                             payload={"name": view.name, "platform": view.platform, "base_url": view.base_url,
                                      "environment": view.environment,
                                      "read_auth": view.read_auth, "demo": view.demo, "web_url": view.web_url,
                                      "read_check": {"status": check["status"], "reason": check["reason"]}})
        self._audit_read_check(principal, "connect", view.connection_id, check["status"], check["reason"])
        return view, check

    def set_web_url(self, connection_id: str, web_url: str | None, principal: Principal) -> AirflowConnectionView:
        """HUMAN ADMIN only (checked by the route): the browser address for links, when it differs from base_url."""
        self._stored(connection_id)
        web_url = self._web_url(web_url)
        self.repo.set_web_url(connection_id, web_url)
        self._c.audit.record(incident_id=f"connection:{connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.AIRFLOW_CONNECTED,
                             payload={"web_url": web_url, "by": principal.principal_id})
        return self.view(connection_id)

    def set_llm_consent(self, connection_id: str, consent: bool, principal: Principal) -> AirflowConnectionView:
        """SPEC B3, HUMAN ADMIN only (checked by the route). Applies from the next LLM request; it never re-runs or
        rewrites a past diagnosis, and what was sent before a withdrawal cannot be recalled from the provider."""
        self._stored(connection_id)
        self._c.store.set_llm_consent(connection_id, consent)
        self._c.audit.record(incident_id=f"connection:{connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.LLM_CONSENT_CHANGED,
                             payload={"by": principal.principal_id, "connection_id": connection_id,
                                      "llm_consent": consent})
        return self.view(connection_id)

    def web_target(self, connection_id: str) -> tuple[str, str] | None:
        """(browser address, API version) for links into this Airflow, or None for FAKE AIRFLOW (no web UI)."""
        view = self.view(connection_id)
        if view.demo:
            return None
        return view.web_url or view.base_url, view.api_version

    def write_status(self, state: Any, fingerprint: str | None) -> tuple[str, str]:
        return write_access_status(state.write_check, credential_version=state.credential_version,
                                   fingerprint=fingerprint, mode=self._c.settings.healing_execution_mode,
                                   now=self._c.clock(), max_age_hours=self._c.settings.write_check_max_age_hours)

    def _fingerprint(self, write: dict[str, str | None]) -> str | None:
        try:
            return self.secrets.fingerprint(write)
        except SecretStoreError:
            return None  # no SECRETS_ENCRYPTION_KEY (DRY_RUN only): never verified

    def _shown(self, stored: StoredConnection) -> AirflowConnectionView:
        state = self.repo.credential_state(stored.view.connection_id)
        update: dict[str, Any] = {"demo": self._is_fake(stored.view.base_url, stored.view.platform),
                                  "credential_version": state.credential_version,
                                  "llm_consent": self._c.store.llm_consent(stored.view.connection_id)}
        if stored.write_secret:
            try:
                fingerprint = self._fingerprint(self.secrets.unseal(stored.write_secret, WRITE))
                status, detail = self.write_status(state, fingerprint)
            except SecretStoreError as exc:
                status, detail = "not_verified", f"write credentials cannot be used: {operator_hint(exc)}"
            update.update(write_access=status, write_access_detail=detail)
        return stored.view.model_copy(update=update)

    def views(self) -> list[AirflowConnectionView]:
        return [self._shown(s) for s in self.repo.list()]

    def view(self, connection_id: str) -> AirflowConnectionView:
        return self._shown(self._stored(connection_id))

    def test(self, connection_id: str, principal: Principal) -> dict[str, Any]:
        """Read-only check of the saved read credentials (the same check as when they are saved). Audited and
        rate-limited like every check, with a per-connection limit for Test."""
        stored = self._stored(connection_id)
        demo = self._is_fake(stored.view.base_url, stored.view.platform)
        self._limit(principal, "test", connection_id, stored.view.base_url)
        try:
            creds = self.secrets.unseal(stored.read_secret, READ)
        except SecretStoreError as exc:
            self._audit_read_check(principal, "test", connection_id, "not_checked", "credentials_unusable")
            # SPEC B4: the reason names the variable, never its value
            return {"ok": False, "status": "not_checked", "reason": "credentials_unusable", "airflow_version": None,
                    "scheduler": None, "detail": f"the saved read credentials cannot be used: {operator_hint(exc)}",
                    "demo": demo}
        check = self.read_check(stored.view.base_url, stored.view.api_version, creds, platform=stored.view.platform)
        self._audit_read_check(principal, "test", connection_id, check["status"], check["reason"])
        return {**check, "demo": demo}

    def read_check(self, base_url: str, api_version: str | None, creds: dict[str, str | None], *,
                   detect: bool = False, platform: str = "airflow") -> dict[str, Any]:
        """GET only, through the guarded read client (SPEC B4, I9), within the configured timeout and deadline
        (api/read_check.py). The result carries a fixed reason only: never a credential, the input or Airflow's text."""
        driver = driver_for(platform)
        try:
            http = self._platform_http(base_url, creds, write=False, platform=platform)
        except (ConnectionRequestError, UnsafeUrlError, ValueError) as exc:
            if detect and api_version is None:  # nothing was asked, so nothing was detected
                return check_result("version_unknown")
            return check_result("error" if type(exc) is ValueError else "blocked", api_version=api_version,
                                source="chosen" if detect else "saved")
        shared = http is self._c.fake_read_http  # the in-process FAKE AIRFLOW client: shared, never closed or retimed
        s = self._c.settings
        try:
            return driver.read_check(http, base_url, api_version,
                                     request_timeout=s.connect_check_request_timeout_seconds,
                                     deadline=s.connect_check_deadline_seconds, monotonic=self._monotonic,
                                     set_timeouts=not shared, detect=detect,
                                     password_auth=not creds.get("token") and bool(creds.get("username")))
        finally:
            if not shared:
                http.close()

    def _limit(self, principal: Principal, action: str, connection_id: str | None, base_url: str) -> None:
        """The check limits (api/read_check.py); a refused attempt is audited (without the host), sends nothing and
        counts nothing."""
        refusal = self.check_limiter.refusal(principal.principal_id,
                                             test_of=connection_id if action == "test" else None,
                                             host=host_key(base_url))
        if refusal is not None:
            self._audit_read_check(principal, action, connection_id, "refused", refusal)
            raise ConnectionRequestError(LIMIT_TEXT[refusal], status=429)

    def _audit_read_check(self, principal: Principal, action: str, connection_id: str | None, outcome: str,
                          reason: str) -> None:
        """CONNECTION_CHECKED for every attempt: who, which action, the connection (once saved), the result and a
        reason code. Never a credential, a reference, a URL, a name or anything else the caller sent."""
        self._c.audit.record(incident_id=f"connection:{connection_id}" if connection_id else "connection-checks",
                             actor=principal.audit_actor, event_type=AuditEventType.CONNECTION_CHECKED,
                             payload={"by": principal.principal_id, "action": action, "connection_id": connection_id,
                                      "result": outcome, "reason": reason})

    def _check_attempt(self, connection_id: str, principal: Principal, credential_version: int) -> None:
        """SPEC B4: in LIVE, at most WRITE_CHECKS_PER_HOUR checks per connection (429 beyond). Audited if refused."""
        if self._c.settings.healing_execution_mode is not ExecutionMode.LIVE:
            return  # nothing but GET is ever sent in DRY_RUN, so nothing to limit
        if not self.write_check_limiter.allow(connection_id):
            self._audit_check(connection_id, principal, credential_version, "refused_rate_limited",
                              f"more than WRITE_CHECKS_PER_HOUR={self._c.settings.write_checks_per_hour} checks "
                              "in the last hour; nothing was sent")
            raise ConnectionRequestError(f"too many write-access checks for this connection: at most "
                                         f"WRITE_CHECKS_PER_HOUR={self._c.settings.write_checks_per_hour} per hour; "
                                         "nothing was sent or changed", status=429)

    def _audit_check(self, connection_id: str, principal: Principal | None, credential_version: int, result: str,
                     detail: str) -> None:
        self._c.audit.record(incident_id=f"connection:{connection_id}",
                             actor=principal.audit_actor if principal is not None else "SYSTEM",
                             event_type=AuditEventType.WRITE_ACCESS_CHECKED,
                             payload={"connection_id": connection_id, "credential_version": credential_version,
                                      "by": principal.principal_id if principal is not None else "SYSTEM",
                                      "result": result, "detail": detail})

    def _record(self, check: WriteAccessResult, credential_version: int, fingerprint: str | None) -> WriteCheckRecord:
        return WriteCheckRecord(status=check.status, detail=check.detail, credential_version=credential_version,
                                fingerprint=fingerprint if check.status == "verified" else None,
                                mode=self._c.settings.healing_execution_mode.value, checked_at=self._c.clock())

    def set_write_credentials(self, connection_id: str, credentials: dict[str, str | None],
                              principal: Principal) -> tuple[AirflowConnectionView, WriteAccessResult]:
        """HUMAN ADMIN only (checked by the route). Saves or replaces write access. Separate from the read
        credentials; in LIVE, checked with one dry-run preview as the write user before they are stored (SPEC B4).
        A save gives the connection a new credential version and blocks its unexecuted plans."""
        stored = self._stored(connection_id)
        if not (credentials.get("token") or (credentials.get("username") and credentials.get("password"))):
            raise ConnectionRequestError("write credentials are required: username and password, or a token")
        try:
            sealed = self.secrets.seal(credentials, WRITE)
            write = self.secrets.unseal(sealed, WRITE)  # a reference not set on the server is refused now, not at Accept
        except SecretStoreError as exc:
            raise ConnectionRequestError(f"write credentials: {operator_hint(exc)}") from exc
        if self._same_account(stored.read_secret, write):
            raise ConnectionRequestError("write access must use a different Airflow account from read access (SPEC "
                                         "B4): these credentials are the read account's. Use the account that may "
                                         "only clear task instances.")
        old_version = self.repo.credential_state(connection_id).credential_version
        new_version = old_version + 1
        self._check_attempt(connection_id, principal, new_version)
        check = self._write_check(connection_id, write)
        refused = check.status == "refused"
        self._audit_check(connection_id, principal, new_version, check.status, check.detail)
        self._c.audit.record(incident_id=f"connection:{connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.AIRFLOW_CONNECTED,
                             payload={"write_credentials": "refused" if refused else "set",
                                      "by": principal.principal_id, "write_check": check.model_dump()})
        if refused:
            raise ConnectionRequestError(f"write access refused: {check.detail}. Nothing was stored.")
        self._replace(connection_id, principal, "write", old_version, write_secret=sealed,
                      write_check=self._record(check, new_version, self._fingerprint(write)),
                      replaced=bool(stored.write_secret))
        return self.view(connection_id), check

    def remove_write_credentials(self, connection_id: str, principal: Principal) -> AirflowConnectionView:
        """HUMAN ADMIN only (checked by the route): the connection keeps its read access and has no write access."""
        stored = self._stored(connection_id)
        if not stored.write_secret:
            raise ConnectionRequestError("no write access is saved for this connection", status=409)
        old_version = self.repo.credential_state(connection_id).credential_version
        self._replace(connection_id, principal, "write", old_version, write_secret=None, write_check=None,
                      event=AuditEventType.AIRFLOW_CREDENTIALS_REMOVED)
        return self.view(connection_id)

    def set_read_credentials(self, connection_id: str, credentials: dict[str, str | None],
                             principal: Principal) -> tuple[AirflowConnectionView, dict[str, Any]]:
        """ENGINEER or ADMIN (checked by the route): replace the read credentials. The base URL and API version
        cannot change here (a different Airflow is a new connection); the read account must differ from the write
        account. Checked like Connect (read_check): refused by Airflow means nothing changes."""
        stored = self._stored(connection_id)
        if not (credentials.get("token") or (credentials.get("username") and credentials.get("password"))):
            self._audit_read_check(principal, "replace_read", connection_id, "refused", "invalid_request")
            raise ConnectionRequestError("read credentials are required: username and password, or a token")
        self._limit(principal, "replace_read", connection_id, stored.view.base_url)
        try:
            sealed = self.secrets.seal(credentials, READ)
            read = self.secrets.unseal(sealed, READ)
        except SecretStoreError as exc:
            self._audit_read_check(principal, "replace_read", connection_id, "refused", "credentials_unusable")
            raise ConnectionRequestError(f"read credentials: {operator_hint(exc)}") from exc
        if stored.write_secret:
            try:
                write = self.secrets.unseal(stored.write_secret, WRITE)
            except SecretStoreError as exc:  # cannot compare: fail closed
                self._audit_read_check(principal, "replace_read", connection_id, "refused", "write_unusable")
                raise ConnectionRequestError("the saved write credentials cannot be resolved to check that the read "
                                             f"account differs ({exc}); fix or remove write access first") from exc
            if self._same(read, write):
                self._audit_read_check(principal, "replace_read", connection_id, "refused", "same_as_write")
                raise ConnectionRequestError("read access must use a different Airflow account from write access "
                                             "(SPEC B4): these credentials are the write account's. Nothing was "
                                             "changed.")
        check = self.read_check(stored.view.base_url, stored.view.api_version, read,
                                platform=stored.view.platform)
        self._audit_read_check(principal, "replace_read", connection_id, check["status"], check["reason"])
        if check["status"] == "refused":
            raise ConnectionRequestError(f"{check['detail']}. Nothing was changed.")
        kind = SecretStore.describe(sealed)
        read_auth = "env_reference" if kind == "env_reference" else SecretStore.auth_kind(credentials)
        old_version = self.repo.credential_state(connection_id).credential_version
        self._replace(connection_id, principal, "read", old_version, read_secret=sealed, read_auth=read_auth,
                      write_check=None)
        return self.view(connection_id), check

    def _replace(self, connection_id: str, principal: Principal, credential: str, old_version: int, *,
                 event: AuditEventType = AuditEventType.AIRFLOW_CREDENTIALS_REPLACED, replaced: bool = True,
                 **changes: Any) -> int:
        """One credential change: new version, audit (no credential, fingerprint or reference value), runtime
        rebuilt on next use, and every unexecuted plan of the connection's pipelines BLOCKED."""
        try:
            new_version = self.repo.replace_credentials(connection_id, expected_version=old_version, **changes)
        except StoreError as exc:
            raise ConnectionRequestError(str(exc), status=409) from exc
        self._runtimes.pop(connection_id, None)
        self._c.audit.record(incident_id=f"connection:{connection_id}", actor=principal.audit_actor, event_type=event,
                             payload={"connection_id": connection_id, "credential": credential,
                                      "old_version": old_version, "new_version": new_version,
                                      "by": principal.principal_id, "replaced": replaced})
        self._block_unexecuted_plans(connection_id, principal)
        return new_version

    def _block_unexecuted_plans(self, connection_id: str, principal: Principal) -> list[str]:
        """SPEC B4: every unexecuted plan (NOT_EXECUTED, pending or approved) of the connection's pipelines is
        BLOCKED, so the run is diagnosed again. QUEUED, RUNNING and UNCERTAIN plans are left to the executor."""
        reason = "Airflow credentials changed"
        store, life = self._c.store, Lifecycle(self._c.store, self._c.audit)
        current = {p.pipeline_id for p in self._c.repo.list_pipelines() if p.connection_id == connection_id}
        blocked: list[str] = []
        for plan in store.all_plans():
            if (plan.execution_status is not ExecutionStatus.NOT_EXECUTED or plan.action_execution_id is not None
                    or plan.approval_status not in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED)):
                continue
            try:
                incident = store.get_incident(plan.incident_id)
            except StoreError:
                continue
            if incident.registration.connection_id != connection_id and incident.event.pipeline_id not in current:
                continue
            if not store.save_plan_if_unexecuted(revalidated(plan, execution_status=ExecutionStatus.BLOCKED,
                                                             block_reason=reason)):
                continue  # it started executing meanwhile: the pre-dispatch check compares the credentials (L8)
            life.record(plan.incident_id, AuditEventType.PLAN_VOIDED_CREDENTIALS_CHANGED,
                        {"reason": reason, "connection_id": connection_id}, actor=principal.audit_actor,
                        remediation_id=plan.remediation_id)
            life.move_if_legal(plan.incident_id, IncidentState.BLOCKED, actor=principal.audit_actor, reason=reason,
                               remediation_id=plan.remediation_id)
            blocked.append(plan.remediation_id)
        return blocked

    def delete(self, connection_id: str, principal: Principal) -> dict[str, Any]:
        """SPEC Part X, HUMAN ADMIN only (checked by the route). Refused with 409 while a plan of its pipelines is in
        flight. Otherwise, in one transaction: credentials, check, consent, name and URLs wiped; its pipelines
        unregistered with their declarations; every unexecuted plan BLOCKED. No request is sent to Airflow."""
        self._stored(connection_id)
        reason = "connection deleted"
        store, life = self._c.store, Lifecycle(self._c.store, self._c.audit)
        pipeline_ids = sorted(p.pipeline_id for p in self._c.repo.list_pipelines() if p.connection_id == connection_id)
        incidents = [r for r in store.list_incidents()
                     if r.registration.connection_id == connection_id or r.event.pipeline_id in pipeline_ids]
        blocked = [revalidated(plan, execution_status=ExecutionStatus.BLOCKED, block_reason=reason)
                   for record in incidents for plan in store.plans_for_incident(record.incident_id)
                   if plan.execution_status is ExecutionStatus.NOT_EXECUTED and plan.action_execution_id is None
                   and plan.approval_status in (ApprovalStatus.PENDING, ApprovalStatus.APPROVED)]
        try:
            self.repo.delete(connection_id, pipeline_ids=pipeline_ids,
                             incident_ids=[r.incident_id for r in incidents], blocked=blocked)
        except StoreError as exc:
            raise ConnectionRequestError(str(exc), status=409) from exc
        self._runtimes.pop(connection_id, None)
        with self._dag_cache_lock:
            for key in [k for k in self._dag_cache if k[0] == connection_id]:
                del self._dag_cache[key]
        for plan in blocked:
            life.record(plan.incident_id, AuditEventType.PLAN_VOIDED_CONNECTION_DELETED,
                        {"reason": reason, "connection_id": connection_id}, actor=principal.audit_actor,
                        remediation_id=plan.remediation_id)
            life.move_if_legal(plan.incident_id, IncidentState.BLOCKED, actor=principal.audit_actor, reason=reason,
                               remediation_id=plan.remediation_id)
        result = {"connection_id": connection_id, "pipelines_unregistered": pipeline_ids,
                  "plans_blocked": [p.remediation_id for p in blocked]}
        self._c.audit.record(incident_id=f"connection:{connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.CONNECTION_DELETED,
                             payload={"by": principal.principal_id, **result})
        return result

    def credentials_rejected(self, connection_id: str, status: int) -> None:
        """SPEC B5: Airflow answered 401 or 403 to the executor's pre-flight: write access is not verified."""
        version = self.repo.credential_state(connection_id).credential_version
        detail = f"write credentials rejected by Airflow ({status}) at execution: use Test write access"
        self.repo.set_write_check(connection_id, version, WriteCheckRecord(
            status="not_verified", detail=detail, credential_version=version, fingerprint=None,
            mode=self._c.settings.healing_execution_mode.value, checked_at=self._c.clock()))
        self._audit_check(connection_id, None, version, "rejected_at_execution", detail)

    def test_write_access(self, connection_id: str, principal: Principal) -> WriteAccessResult:
        """Test write access (HUMAN ADMIN, checked by the route): the same LIVE-only dry-run preview, on demand. The
        result is recorded with the current credential version and fingerprint (SPEC B4)."""
        stored = self._stored(connection_id)
        if not stored.write_secret:
            raise ConnectionRequestError("no write access is saved for this connection", status=409)
        version = self.repo.credential_state(connection_id).credential_version
        self._check_attempt(connection_id, principal, version)
        try:
            write = self.secrets.unseal(stored.write_secret, WRITE)
        except SecretStoreError as exc:
            self._audit_check(connection_id, principal, version, "not_verified", f"write credentials: {exc}")
            raise ConnectionRequestError(f"write credentials: {operator_hint(exc)}") from exc
        check = self._write_check(connection_id, write)
        self.repo.set_write_check(connection_id, version, self._record(check, version, self._fingerprint(write)))
        self._audit_check(connection_id, principal, version, check.status, check.detail)
        self._c.audit.record(incident_id=f"connection:{connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.AIRFLOW_CONNECTED,
                             payload={"write_access_tested": True, "by": principal.principal_id,
                                      "write_check": check.model_dump()})
        return check

    def _write_check(self, connection_id: str, write: dict[str, str | None]) -> WriteAccessResult:
        """SPEC B4: in LIVE only, one dry-run preview as the write user for the latest run of a pipeline imported
        from this connection. In DRY_RUN nothing but GET is sent to Airflow (I9)."""
        if self._c.settings.healing_execution_mode is not ExecutionMode.LIVE:
            return WriteAccessResult(status="not_verified", detail="not verified in DRY_RUN: in DRY_RUN nothing but "
                                                                   "GET is sent to Airflow")
        pipelines = sorted((p for p in self._c.repo.list_pipelines() if p.connection_id == connection_id and
                            p.task_policies), key=lambda p: p.pipeline_id)
        if not pipelines:
            return WriteAccessResult(status="not_verified", detail="no pipeline is imported from this connection yet; "
                                                                   "use Test write access after importing one")
        pipeline = pipelines[0]
        view = self._stored(connection_id).view
        try:
            adapter = self.runtime(connection_id).adapter
            http = self._platform_http(view.base_url, write, write=True, platform=view.platform)
        except (AdapterError, ConnectionRequestError, SecretStoreError, UnsafeUrlError, ValueError) as exc:
            return WriteAccessResult(status="not_verified", dag_id=pipeline.pipeline_id,
                                     detail=f"could not prepare the check: {type(exc).__name__}")
        try:  # SPEC Z3.2: the platform's own check that changes nothing
            return driver_for(view.platform).write_check(view, adapter, http, pipeline.pipeline_id,
                                                         list(pipeline.task_policies))
        except (AdapterError, UnknownPlatformError, ValueError) as exc:
            return WriteAccessResult(status="not_verified", dag_id=pipeline.pipeline_id,
                                     detail=f"could not read the runs to preview: {type(exc).__name__}")
        finally:
            if not self._is_fake(view.base_url, view.platform):
                http.close()

    def _same_account(self, read_sealed: str, write: dict[str, str | None]) -> bool:
        """True when the write credentials name the read account: the same token, or the same username (case
        ignored). Compared in memory only; no value is returned, logged or shown."""
        try:
            read = self.secrets.unseal(read_sealed, READ)
        except SecretStoreError:
            return False  # the read side cannot be resolved here; the connection test reports that separately
        return self._same(read, write)

    @staticmethod
    def _same(read: dict[str, str | None], write: dict[str, str | None]) -> bool:
        if read.get("token") and read.get("token") == write.get("token"):
            return True
        read_user, write_user = read.get("username"), write.get("username")
        return bool(read_user and write_user and read_user.casefold() == write_user.casefold())

    # ------------------------------------------------------------------ runtime

    def runtime(self, connection_id: str) -> ConnectionRuntime:
        if connection_id in self._runtimes:
            return self._runtimes[connection_id]
        stored = self._stored(connection_id)
        view = stored.view
        driver: PlatformDriver = driver_for(view.platform)  # SPEC Z3.2; an unknown platform raises ValueError
        creds = self.secrets.unseal(stored.read_secret, READ)
        read_http = self._platform_http(view.base_url, creds, write=False, platform=view.platform)
        adapter = driver.build_adapter(view, read_http, demo=self._is_fake(view.base_url, view.platform),
                                       max_log_bytes=self._c.settings.max_log_bytes,
                                       max_evidence_bytes=self._c.settings.max_evidence_bytes, clock=self._c.clock)
        backend: RemediationExecutor | None = None
        if stored.write_secret:  # credentials resolved per request (and checked before dispatch, SPEC B5)
            backend = driver.build_executor(view, self._write_http(connection_id, view.base_url, view.platform))
        orchestrator = self._c.build_orchestrator(adapter, backend, ConnectionWriteAccess(self, connection_id))
        runtime = ConnectionRuntime(view, adapter, backend, orchestrator)
        self._runtimes[connection_id] = runtime
        return runtime

    def runtimes(self) -> list[ConnectionRuntime]:
        out = []
        for stored in self.repo.list():
            try:
                out.append(self.runtime(stored.view.connection_id))
            except (SecretStoreError, UnsafeUrlError, ConnectionRequestError, ValueError) as exc:
                _log.warning("connection_unavailable", extra={"connection_id": stored.view.connection_id,
                                                              "error": type(exc).__name__})
        return out

    # ------------------------------------------------------------------ discovery + failed runs

    def dags(self, connection_id: str, *, limit: int = 20, offset: int = 0, refresh: bool = False) -> dict[str, Any]:
        """One page of the DAGs this connection's read account can see, each with its task ids. The list (up to
        DAG_LIST_CAP) and each DAG's tasks are cached per connection and credential version for DAG_CACHE_TTL on
        the server clock; tasks are read only for the DAGs on the page. GET only. Raises AdapterError."""
        adapter = self.runtime(connection_id).adapter
        version = self.repo.credential_state(connection_id).credential_version
        now = self._c.clock()
        key = (connection_id, version)
        with self._dag_cache_lock:
            if refresh:
                self._dag_cache = {k: v for k, v in self._dag_cache.items() if k[:2] != key}
            cached = self._dag_cache.get(key + ("*",))
            if cached is None or now - cached[0] >= DAG_CACHE_TTL:
                summaries, skipped, truncated = adapter.list_dag_summaries(cap=DAG_LIST_CAP)
                cached = (now, (summaries, skipped, truncated))
                self._dag_cache = {k: v for k, v in self._dag_cache.items() if k[:2] != key}  # tasks too: re-read
                self._dag_cache[key + ("*",)] = cached
            summaries, skipped, truncated = cached[1]
        registered = {p.pipeline_id: p for p in self._c.repo.list_pipelines()}
        out = []
        for dag in summaries[offset: offset + limit]:
            with self._dag_cache_lock:
                tasks = self._dag_cache.get(key + (dag["pipeline_id"],))
            if tasks is None or now - tasks[0] >= DAG_CACHE_TTL:
                tasks = (now, adapter.task_operators(dag["pipeline_id"]))  # one GET: task ids and operator names
                with self._dag_cache_lock:
                    self._dag_cache[key + (dag["pipeline_id"],)] = tasks
            reg = registered.get(dag["pipeline_id"])
            mine = reg is not None and reg.connection_id == connection_id
            out.append({**dag, "task_ids": list(tasks[1]), "tasks": task_defaults(reg if mine else None, tasks[1]),
                        "registered": mine,
                        "registered_elsewhere": reg is not None and reg.connection_id != connection_id})
        return {"dags": out, "total": len(summaries), "skipped": skipped, "truncated": truncated,
                "limit": limit, "offset": offset}

    def _latest(self, incident_ids: list[str]) -> tuple[str | None, str | None, bool, str]:
        """The newest incident for a failed run (following superseded_by), its state, whether an explicit re-triage
        would open a new one (SPEC Part N), and why not when it would be refused. Read-only: nothing is recorded."""
        live = [i for i in incident_ids if not self._is_superseded(i)]
        if not live:
            return (incident_ids[0] if incident_ids else None), None, False, ""
        record = self._c.store.get_incident(live[0])
        try:  # the same check the re-triage itself applies (SPEC Part N), read-only
            allowed, note = self._c.orchestrator_for_incident(record.incident_id).retriage_check(record.incident_id)
        except Exception:  # noqa: BLE001 - an incident whose connection is gone is not offered
            allowed, note = False, ""
        limit = self._c.settings.max_healing_cycles
        if not allowed and not note and self._unverifiable(record):  # re-triage blocks such a plan first
            if record.investigation_cycle + 1 > limit:
                note = (f"this run has had {record.investigation_cycle} investigation cycle(s) "
                        f"(MAX_HEALING_CYCLES={limit}); it needs a person")
            else:
                allowed = True
        return record.incident_id, record.state.value, allowed, f"Not offered: {note}." if note else ""

    def _dry_run_complete(self, incident_id: str | None, state: str | None) -> bool:
        """Display only: the latest incident ended solely because a DRY_RUN finished (core/remediation/outcome.py)."""
        if incident_id is None or state is None:
            return False
        record = self._c.store.get_incident(incident_id)
        return ended_by_dry_run_only(record.state, self._c.audit.events(incident_id),
                                     self._c.store.plans_for_incident(incident_id))

    def _is_superseded(self, incident_id: str) -> bool:
        try:
            return self._c.store.get_incident(incident_id).superseded_by is not None
        except StoreError:
            return True

    def _unverifiable(self, record: Any) -> bool:
        """A pending plan resting on evidence that fails its integrity check (e.g. legacy data): re-triage blocks it."""
        status = check_integrity(record.evidence, recorded_digests(self._c.audit.events(record.incident_id)))
        bad = {i for i, s in status.items() if s is not IntegrityStatus.OK}
        for remediation_id in record.plan_ids:
            plan = self._c.store.get_plan(remediation_id)
            if (plan.execution_status.value == "NOT_EXECUTED" and plan.approval_status.value in ("PENDING", "APPROVED")
                    and set(plan.cause_cleared_evidence_ids) & bad):
                return True
        return False

    def failed_runs(self, connection_id: str, *, limit: int, offset: int, per_pipeline: int = 10) -> dict[str, Any]:
        runtime = self.runtime(connection_id)
        adapter, api_version = runtime.adapter, runtime.view.api_version
        incidents: dict[tuple[str, str], list[str]] = defaultdict(list)
        for record in self._c.store.list_incidents():
            incidents[(record.event.pipeline_id, record.event.execution_id)].append(record.incident_id)
        runs: dict[tuple[str, str], dict[str, Any]] = {}
        errors: list[str] = []
        for reg in self._c.repo.list_pipelines():
            if reg.connection_id != connection_id:
                continue
            try:
                failures = adapter.recent_failures(reg.pipeline_id, per_pipeline)
            except AdapterError as exc:
                errors.append(f"{reg.pipeline_id}: {plain_read_failure(exc, 'runs', api_version)}")
                continue
            for f in failures:
                key = (f["dag_id"], f["dag_run_id"])
                run = runs.setdefault(key, {"pipeline_id": f["dag_id"], "dag_run_id": f["dag_run_id"],
                                            "failed_tasks": [], "failed_at": None, "logical_date": f.get("logical_date"),
                                            "incident_ids": incidents.get(key, [])})
                run["failed_tasks"].append(f["task_id"])
                if f.get("end_date") and (run["failed_at"] is None or f["end_date"] > run["failed_at"]):
                    run["failed_at"] = f["end_date"]
        items = sorted(runs.values(), key=lambda r: r["failed_at"] or "", reverse=True)
        for item in items:
            item["failed_tasks"] = sorted(set(item["failed_tasks"]))
            item["incident_exists"] = bool(item["incident_ids"])
            (item["latest_incident_id"], item["latest_state"], item["can_retriage"],
             item["retriage_note"]) = self._latest(item["incident_ids"])
            item["latest_dry_run_complete"] = self._dry_run_complete(item["latest_incident_id"], item["latest_state"])
        return {"items": items[offset: offset + limit], "total": len(items), "offset": offset, "limit": limit,
                "errors": errors, "demo": adapter.is_demo, "read_at": self._c.clock().isoformat()}
