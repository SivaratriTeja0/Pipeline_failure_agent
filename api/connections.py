"""Connected Airflows (Phase 7, X1/X2): stored connections and their runtime wiring.

Each connection gets its own GET-only read client and AirflowAdapter, built on an SSRF-guarded HTTP client
(``adapters.airflow.safe_http``), and its own HealingOrchestrator sharing the one store, audit log and
approval service. An executor (the only mutating client, built in actions/) exists for a connection only
after a HUMAN ADMIN stored separate write credentials; connecting read access never enables healing.

Credentials are sealed by ``security.secret_store`` and unsealed only here, when a client is built. They
never appear in responses, audit payloads, logs, notifications or LLM prompts.

DEMO MODE: the base URL ``http://fake-airflow`` maps to the in-process FAKE AIRFLOW (DEMO), labeled.
"""

import secrets as _secrets
import threading
import time
from collections import defaultdict, deque
from typing import TYPE_CHECKING, Any

import httpx

from actions.airflow_actions import AirflowActionConfig, WriteAccessResult, build_airflow_executor, check_write_access
from adapters.airflow.adapter import AirflowAdapter
from adapters.airflow.client import AirflowReadClient, AirflowReadConfig
from adapters.airflow.safe_http import build_guarded_client, client_auth
from adapters.base.interfaces import AdapterError, RemediationExecutor
from actions.store import StoreError
from api.orchestrator import HealingOrchestrator
from core.evidence.integrity import IntegrityStatus, check_integrity, recorded_digests
from core.logging_setup import get_logger
from core.models.auth import Principal
from core.models.enums import AuditEventType, ExecutionMode
from core.models.guided import AirflowConnectionView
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
SUPPORTED_VERSIONS = ("v1", "v2")  # v1: Airflow 2.x (basic auth or token); v2: Airflow 3.x (token only)


class ConnectionRequestError(ValueError):
    """A connection request was refused (bad URL, credentials, unknown id). Message is safe to show."""

    def __init__(self, message: str, status: int = 422) -> None:
        super().__init__(message)
        self.status = status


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


class ConnectionRuntime:
    def __init__(self, view: AirflowConnectionView, adapter: AirflowAdapter, backend: RemediationExecutor | None,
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

    # ------------------------------------------------------------------ helpers

    def _is_fake(self, base_url: str) -> bool:
        return (base_url.rstrip("/") == FAKE_BASE_URL and self._c.settings.demo_mode
                and self._c.fake_read_http is not None)

    def _validate_url(self, base_url: str) -> None:
        if self._is_fake(base_url):
            return
        try:
            check_base_url(base_url, self.policy, self._resolver)
        except UnsafeUrlError as exc:
            raise ConnectionRequestError(f"URL refused: {exc}") from exc

    def _http(self, base_url: str, creds: dict[str, str | None], *, write: bool) -> httpx.Client:
        if self._is_fake(base_url):
            fake = self._c.fake_write_http if write else self._c.fake_read_http
            assert fake is not None
            return fake
        target = check_base_url(base_url, self.policy, self._resolver)
        auth, headers = client_auth(creds.get("username"), creds.get("password"), creds.get("token"))
        return build_guarded_client(target, self.policy, auth=auth, headers=headers, resolver=self._resolver,
                                    inner=self._transport)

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

    def create(self, *, name: str, base_url: str, api_version: str, environment: str, credentials: dict[str, str | None],
               principal: Principal, web_url: str | None = None) -> AirflowConnectionView:
        if api_version not in SUPPORTED_VERSIONS:
            raise ConnectionRequestError(f"API version {api_version!r} is not supported (supported: {SUPPORTED_VERSIONS})")
        base_url = base_url.strip().rstrip("/")
        self._validate_url(base_url)
        web_url = self._web_url(web_url)
        if not (credentials.get("token") or (credentials.get("username") and credentials.get("password"))):
            raise ConnectionRequestError("read credentials are required: username and password, or a token")
        try:
            sealed = self.secrets.seal(credentials, READ)
        except SecretStoreError as exc:
            raise ConnectionRequestError(str(exc)) from exc
        kind = SecretStore.describe(sealed)
        view = AirflowConnectionView(
            connection_id="conn-" + _secrets.token_hex(6), name=name.strip()[:128], base_url=base_url,
            api_version=api_version, environment=environment.strip()[:64],
            read_auth="env_reference" if kind == "env_reference" else SecretStore.auth_kind(credentials),
            created_by=principal.principal_id, created_at=self._c.clock(), demo=self._is_fake(base_url),
            web_url=web_url)
        self.repo.save(view, sealed)
        self._c.audit.record(incident_id=f"connection:{view.connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.AIRFLOW_CONNECTED,
                             payload={"name": view.name, "base_url": view.base_url, "environment": view.environment,
                                      "read_auth": view.read_auth, "demo": view.demo, "web_url": view.web_url})
        return view

    def set_web_url(self, connection_id: str, web_url: str | None, principal: Principal) -> AirflowConnectionView:
        """HUMAN ADMIN only (checked by the route): the browser address for links, when it differs from base_url."""
        self._stored(connection_id)
        web_url = self._web_url(web_url)
        self.repo.set_web_url(connection_id, web_url)
        self._c.audit.record(incident_id=f"connection:{connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.AIRFLOW_CONNECTED,
                             payload={"web_url": web_url, "by": principal.principal_id})
        return self.view(connection_id)

    def web_target(self, connection_id: str) -> tuple[str, str] | None:
        """(browser address, API version) for links into this Airflow, or None for FAKE AIRFLOW (no web UI)."""
        view = self.view(connection_id)
        if view.demo:
            return None
        return view.web_url or view.base_url, view.api_version

    def views(self) -> list[AirflowConnectionView]:
        return [s.view.model_copy(update={"demo": self._is_fake(s.view.base_url)}) for s in self.repo.list()]

    def view(self, connection_id: str) -> AirflowConnectionView:
        stored = self._stored(connection_id)
        return stored.view.model_copy(update={"demo": self._is_fake(stored.view.base_url)})

    def test(self, connection_id: str) -> dict[str, Any]:
        """Read-only check: health and version through the read client."""
        try:
            client = self.runtime(connection_id).adapter.read_client
            version = client.version()
            health = client.health()
        except (AdapterError, ConnectionRequestError, SecretStoreError, UnsafeUrlError, ValueError) as exc:
            return {"ok": False, "detail": f"{type(exc).__name__}: {exc}"}
        return {"ok": True, "airflow_version": version.version,
                "scheduler": health.scheduler.status if health.scheduler else None,
                "demo": self._is_fake(self._stored(connection_id).view.base_url)}

    def set_write_credentials(self, connection_id: str, credentials: dict[str, str | None],
                              principal: Principal) -> tuple[AirflowConnectionView, WriteAccessResult]:
        """HUMAN ADMIN only (checked by the route). Separate from the read credentials; in LIVE, checked with one
        dry-run preview as the write user before they are stored (SPEC B4)."""
        self._stored(connection_id)
        if not (credentials.get("token") or (credentials.get("username") and credentials.get("password"))):
            raise ConnectionRequestError("write credentials are required: username and password, or a token")
        try:
            sealed = self.secrets.seal(credentials, WRITE)
            write = self.secrets.unseal(sealed, WRITE)  # a reference not set on the server is refused now, not at Accept
        except SecretStoreError as exc:
            raise ConnectionRequestError(f"write credentials: {exc}") from exc
        if self._same_account(self._stored(connection_id).read_secret, write):
            raise ConnectionRequestError("write access must use a different Airflow account from read access (SPEC "
                                         "B4): these credentials are the read account's. Use the account that may "
                                         "only clear task instances.")
        check = self._write_check(connection_id, write)
        refused = check.status == "refused"
        self._c.audit.record(incident_id=f"connection:{connection_id}", actor=principal.audit_actor,
                             event_type=AuditEventType.AIRFLOW_CONNECTED,
                             payload={"write_credentials": "refused" if refused else "set",
                                      "by": principal.principal_id, "write_check": check.model_dump()})
        if refused:
            raise ConnectionRequestError(f"write access refused: {check.detail}. Nothing was stored.")
        self.repo.set_write_secret(connection_id, sealed)
        self._runtimes.pop(connection_id, None)  # rebuilt with an executor on next use
        return self.view(connection_id), check

    def test_write_access(self, connection_id: str, principal: Principal) -> WriteAccessResult:
        """Test write access (HUMAN ADMIN, checked by the route): the same LIVE-only dry-run preview, on demand."""
        stored = self._stored(connection_id)
        if not stored.write_secret:
            raise ConnectionRequestError("no write access is saved for this connection", status=409)
        try:
            write = self.secrets.unseal(stored.write_secret, WRITE)
        except SecretStoreError as exc:
            raise ConnectionRequestError(f"write credentials: {exc}") from exc
        check = self._write_check(connection_id, write)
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
        try:
            runs = self.runtime(connection_id).adapter.read_client.list_dag_runs(pipeline.pipeline_id, limit=1)
        except (AdapterError, ConnectionRequestError, SecretStoreError, UnsafeUrlError, ValueError) as exc:
            return WriteAccessResult(status="not_verified", dag_id=pipeline.pipeline_id,
                                     detail=f"could not read the DAG runs to preview: {type(exc).__name__}")
        if not runs:
            return WriteAccessResult(status="not_verified", dag_id=pipeline.pipeline_id,
                                     detail=f"{pipeline.pipeline_id} has no DAG run to preview yet")
        view = self._stored(connection_id).view
        http = self._http(view.base_url, write, write=True)
        try:
            return check_write_access(AirflowActionConfig(base_url=view.base_url, api_version=view.api_version), http,
                                      pipeline.pipeline_id, runs[0].dag_run_id, list(pipeline.task_policies))
        finally:
            if not self._is_fake(view.base_url):
                http.close()

    def _same_account(self, read_sealed: str, write: dict[str, str | None]) -> bool:
        """True when the write credentials name the read account: the same token, or the same username (case
        ignored). Compared in memory only; no value is returned, logged or shown."""
        try:
            read = self.secrets.unseal(read_sealed, READ)
        except SecretStoreError:
            return False  # the read side cannot be resolved here; the connection test reports that separately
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
        creds = self.secrets.unseal(stored.read_secret, READ)
        read_http = self._http(view.base_url, creds, write=False)
        fake = self._is_fake(view.base_url)
        read_config = AirflowReadConfig(base_url=view.base_url, api_version=view.api_version,
                                        max_log_bytes=self._c.settings.max_log_bytes)
        adapter = AirflowAdapter(AirflowReadClient(read_config, http=read_http), demo=fake,
                                 max_log_bytes=self._c.settings.max_evidence_bytes, clock=self._c.clock)
        backend: RemediationExecutor | None = None
        if stored.write_secret:
            write_creds = self.secrets.unseal(stored.write_secret, WRITE)
            write_http = self._http(view.base_url, write_creds, write=True)
            backend = build_airflow_executor(AirflowActionConfig(base_url=view.base_url, api_version=view.api_version),
                                             http=write_http)
        orchestrator = self._c.build_orchestrator(adapter, backend)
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

    def dags(self, connection_id: str) -> list[dict[str, Any]]:
        registered = {p.pipeline_id: p for p in self._c.repo.list_pipelines()}
        out = []
        for dag in self.runtime(connection_id).adapter.list_pipelines():
            reg = registered.get(dag["pipeline_id"])
            out.append({**dag, "registered": reg is not None and reg.connection_id == connection_id,
                        "registered_elsewhere": reg is not None and reg.connection_id != connection_id})
        return out

    def _latest(self, incident_ids: list[str]) -> tuple[str | None, str | None, bool, str]:
        """The newest incident for a failed run (following superseded_by), its state, whether an explicit re-triage
        would open a new one (SPEC Part N), and why not when it would be refused. Read-only: nothing is recorded."""
        live = [i for i in incident_ids if not self._is_superseded(i)]
        if not live:
            return (incident_ids[0] if incident_ids else None), None, False, ""
        record = self._c.store.get_incident(live[0])
        supersedable = {"BLOCKED", "REJECTED", "EXPIRED", "CANCELLED"}
        eligible = record.state.value in supersedable or self._unverifiable(record)
        limit = self._c.settings.max_healing_cycles
        if eligible and record.investigation_cycle + 1 > limit:
            return (record.incident_id, record.state.value, False,
                    f"Not offered: this run has had {record.investigation_cycle} investigation cycle(s) "
                    f"(MAX_HEALING_CYCLES={limit}); it needs a person.")
        return record.incident_id, record.state.value, eligible, ""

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
        adapter = self.runtime(connection_id).adapter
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
                errors.append(f"{reg.pipeline_id}: {exc}")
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
