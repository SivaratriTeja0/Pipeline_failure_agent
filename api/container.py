"""Application wiring: settings -> database, auth, adapters, executors, LLM, notifier, orchestrators.

Airflow wiring (read side always GET-only; write side only through actions/):
- AIRFLOW_API_BASE_URL set  -> real AirflowReadClient (AIRFLOW_READ_*); the action client is built only
                               when AIRFLOW_WRITE_* credentials exist and the mode is DRY_RUN. In LIVE the
                               env-configured Airflow has no executor (healing NOT_APPLICABLE): LIVE healing
                               runs only through a connection's own write access (SPEC B5).
- unset and DEMO_MODE=true  -> FAKE AIRFLOW (DEMO) served in-process (scenario FAKE_AIRFLOW_SCENARIO),
                               labeled everywhere.
- unset otherwise           -> Airflow pipelines cannot be triaged (503).
The Generic adapter (manual evidence, investigation only) is always available.
"""

import os
import re
import threading
import time
from collections.abc import Callable, Mapping
from datetime import datetime
from typing import Any

import httpx
from pydantic import BaseModel

from actions.airflow_actions import AirflowActionConfig, build_airflow_executor
from actions.store import StoreError
from actions.write_access import WriteAccess
from adapters.airflow.adapter import AirflowAdapter
from adapters.airflow.client import AirflowReadClient, AirflowReadConfig
from adapters.base.interfaces import PipelineAdapter, RemediationExecutor
from adapters.generic.adapter import GenericAdapter
from agent.llm_budget import LLMBudget, limits_from_settings
from agent.llm_consent import NO_CONSENT_CONNECTION, NO_CONSENT_WITHOUT_CONNECTION, ConsentGatedProvider
from agent.llm_provider import LLMProvider, build_provider
from agent.mock_llm import scripted_triage
from api.orchestrator import HealingOrchestrator
from core.config import AuthProviderName, ConfigurationError, Settings, validate_startup
from core.incidents.dedup import IncidentIndex
from core.logging_setup import get_logger
from core.models.base import utcnow
from core.models.auth import Principal
from core.models.enums import AuditEventType, IncidentState, LLMMode
from core.models.pipeline import PipelineRegistration
from core.remediation.audit import AuditLog
from database.repository import (
    CardRepository,
    Database,
    Repository,
    SqlAuditStore,
    SqlCredentialStore,
    SqlHealingStore,
    SqlPrincipalStore,
)
from database.schema import SCHEMA_VERSION, SchemaVersionError, bind_customer, database_label, require_current
from notifications.notifier import Notifier, build_notifier
from security.auth import AuthProvider, DemoAuthProvider, PasswordLogin, TokenAuthProvider
from security.credential_refs import CredentialReferenceError, ReferencePolicy
from security.url_safety import UnsafeUrlError, check_web_url

_log = get_logger(__name__)
NO_PROXY_LIST = "none (X-Forwarded-For is ignored)"  # SPEC Part M startup line
_CUSTOMER_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
DEMO_CUSTOMER = "demo"


def deployment_customer(settings: Settings) -> str:
    """SPEC A8: the one customer this deployment serves. Required outside DEMO_MODE; a DEMO_MODE deployment without
    one is bound to "demo", so its database can never later be served to a customer."""
    customer = settings.deployment_customer_id
    if not customer:
        if settings.demo_mode:
            return DEMO_CUSTOMER
        raise ConfigurationError("DEPLOYMENT_CUSTOMER_ID is required outside DEMO_MODE: the one customer this "
                                 "deployment serves (SPEC A8)")
    if not _CUSTOMER_ID.fullmatch(customer):
        raise ConfigurationError("DEPLOYMENT_CUSTOMER_ID must be 1 to 64 ASCII letters, digits, '.', '_' or '-', "
                                 "starting with a letter or digit")
    return customer

FAKE_AIRFLOW_LABEL = "FAKE AIRFLOW (DEMO)"


class Banners(BaseModel):
    """Persistent UI banners (spec Part P)."""

    llm_mode: LLMMode
    demo_mode: bool
    dry_run: bool
    fake_airflow: bool
    healing_enabled: bool
    execution_mode: str
    auth_provider: str
    halted: bool
    demo_clock: bool = False
    state_only_verification: bool = True


class DemoClock:
    """Labeled demo clock: DEMO_NOW + real elapsed time. Used only with FAKE AIRFLOW (DEMO)."""

    label = "DEMO CLOCK"

    def __init__(self) -> None:
        from demo.scenarios.run_triage import DEMO_NOW

        self._origin = DEMO_NOW
        self._started = utcnow()

    def __call__(self) -> datetime:
        return self._origin + (utcnow() - self._started)


class AppContainer:
    def __init__(
        self,
        settings: Settings,
        env: Mapping[str, str] | None = None,
        *,
        clock: Callable[[], datetime] = utcnow,
        sleep: Callable[[float], None] = time.sleep,
        provider: LLMProvider | None = None,
        airflow_http: httpx.Client | None = None,
        airflow_write_http: httpx.Client | None = None,
        fake_airflow_state: Any = None,
        notifier: Notifier | None = None,
        url_resolver: Any = None,
        connection_transport: httpx.BaseTransport | None = None,
    ) -> None:
        validate_startup(settings)  # fail fast on unsafe configuration (B5)
        e = dict(os.environ if env is None else env)
        try:  # SPEC B4: which env: credential references are allowed, per purpose; a bad list stops startup
            self.credential_refs = ReferencePolicy.from_env(e, demo_mode=settings.demo_mode)
        except CredentialReferenceError as exc:
            raise ConfigurationError(str(exc)) from exc
        _log.info("credential_reference_names", extra=self.credential_refs.matched_names(e))  # names only
        # SPEC Part M: which proxy entries are in effect (addresses only; nothing else reads X-Forwarded-For)
        _log.info("proxy_lists_in_effect", extra={
            "TRUSTED_PROXIES": ", ".join(settings.trusted_proxies) or NO_PROXY_LIST,
            "TRUSTED_UI_SERVERS": ", ".join(settings.trusted_ui_servers) or NO_PROXY_LIST})
        uses_fake = airflow_http is None and not e.get("AIRFLOW_API_BASE_URL") and settings.demo_mode
        if uses_fake and clock is utcnow:
            # FAKE AIRFLOW (DEMO) fixtures are dated around DEMO_NOW; run the demo on a clock that starts
            # there and advances in real time, so "after the failure" comparisons behave as in the demo.
            clock = DemoClock()
        if isinstance(clock, DemoClock) and not settings.demo_mode:
            # SPEC F1: declarations (and everything else) are timed by the real clock outside DEMO_MODE
            raise ConfigurationError("the DEMO CLOCK can only be used in DEMO_MODE")
        self.settings = settings
        self.env = e
        self.clock = clock
        self.lock = threading.RLock()  # serializes state-changing operations within this process
        self.poller: Any = None  # SPEC Z11: set by the API lifespan when the background sweepers run
        self.auto_registrar: Any = None
        customer = deployment_customer(settings)  # SPEC A8: checked before the database is opened or created
        self.db = Database(settings.database_url)
        self._check_deployment(customer)  # SPEC B6 and A8: nothing is written before both checks pass
        self.repo = Repository(self.db)
        self.cards = CardRepository(self.db)
        self.store = SqlHealingStore(self.db)
        self.audit_store = SqlAuditStore(self.db)
        self.audit = AuditLog(self.audit_store, clock=clock)
        self._record_deployment_bound(customer)
        self.principals = SqlPrincipalStore(self.db)
        # Password sign-in exists only with the token provider; demo auth has fixed principals and no login.
        self.login: PasswordLogin | None = None
        if settings.auth_provider is AuthProviderName.DEMO:
            self.auth: AuthProvider = DemoAuthProvider(settings)
        else:
            self.login = PasswordLogin(self.principals, SqlCredentialStore(self.db),
                                       session_ttl_minutes=settings.session_ttl_minutes)
            self.auth = TokenAuthProvider(self.principals, sessions=self.login)
        self.notifier = notifier or build_notifier(e)
        if not (e.get("NOTIFY_SLACK_WEBHOOK_URL") or e.get("NOTIFY_SMTP_HOST")):
            _log.warning("notices_console_only", extra={  # SPEC Part Q
                "detail": "no Slack or email channel is configured: notices, including approver self-added and "
                          "healing setup requested, reach only the console"})
        self.ui_base_url = e.get("UI_BASE_URL") or "http://localhost:8501"
        self.llm_budget: LLMBudget | None = None
        if provider is None and settings.llm_backend is not None:
            self.llm_budget = LLMBudget(limits_from_settings(settings))
        if provider is None and settings.llm_backend is None and settings.llm_key_present:
            _log.warning("llm_key_present_but_live_llm_not_allowed",
                         extra={"detail": "an LLM API key is set but ALLOW_LIVE_LLM is not true: using the MOCK"})
        self.provider = provider or build_provider(settings.llm_backend, scripted_triage, self.llm_budget)
        # SPEC B3: orchestrators reach the provider only through the per-connection consent gate (read at each request)
        self.gated_provider = ConsentGatedProvider(self.provider)
        self.index = IncidentIndex()
        self.fake_airflow = False
        self.fake_airflow_state = fake_airflow_state
        self.fake_read_http: httpx.Client | None = None
        self.fake_write_http: httpx.Client | None = None
        self._sleep = sleep

        self.adapters: dict[str, PipelineAdapter] = {"generic": GenericAdapter(clock=clock)}
        self.backends: dict[str, RemediationExecutor | None] = {"generic": None}
        airflow = self._airflow(e, airflow_http, airflow_write_http)
        if airflow is not None:
            self.adapters["airflow"], self.backends["airflow"] = airflow

        self.orchestrators = {platform: self.build_orchestrator(adapter, self.backends[platform])
                              for platform, adapter in self.adapters.items()}
        from api.connections import ConnectionManager

        self.connections = ConnectionManager(self, resolver=url_resolver, transport=connection_transport)

    def _check_deployment(self, customer: str) -> None:
        """SPEC B6: the schema version must be this build's; A8: the database must belong to this customer.
        Either refusal leaves the database exactly as it was. A database's first start binds it."""
        label = database_label(self.settings.database_url)
        try:
            _, bound = require_current(self.db, label)
        except SchemaVersionError as exc:
            raise ConfigurationError(str(exc)) from exc
        if bound and bound != customer:
            raise ConfigurationError(
                f"the database {label} belongs to customer {bound!r}, but this deployment is {customer!r} "
                "(DEPLOYMENT_CUSTOMER_ID). Nothing was changed. Point DATABASE_URL at this customer's own database, "
                "or correct DEPLOYMENT_CUSTOMER_ID.")
        if not bound:
            bind_customer(self.db, customer)

    def _record_deployment_bound(self, customer: str) -> None:
        """A8: the audit chain names the customer. First event of a new database; appended (never inserted
        earlier) at the first start of a database upgraded with the README's statements."""
        if any(e.event_type is AuditEventType.DEPLOYMENT_BOUND for e in self.audit_store.for_incident("deployment")):
            return
        self.audit.record(incident_id="deployment", actor="SYSTEM", event_type=AuditEventType.DEPLOYMENT_BOUND,
                          payload={"customer_id": customer, "schema_version": SCHEMA_VERSION})

    def build_orchestrator(self, adapter: PipelineAdapter, backend: RemediationExecutor | None,
                           write_access: WriteAccess | None = None) -> HealingOrchestrator:
        """Every orchestrator shares the one store, audit chain, auth provider and approval rules. A connection's
        orchestrator also gets that connection's write access (SPEC B5)."""
        return HealingOrchestrator(
            adapter=adapter, provider=self.gated_provider, settings=self.settings, audit=self.audit, store=self.store,
            auth=self.auth, backend=backend, clock=self.clock, sleep=self._sleep, notifier=self.notifier,
            report_sink=self.repo.save_report, card_sink=self.cards.save, card_source=self.cards.latest,
            ui_base_url=self.ui_base_url,
            write_access=write_access, llm_consent=self.llm_consent_refusal)

    def llm_consent_refusal(self, registration: PipelineRegistration) -> str | None:
        """SPEC B3: None when this pipeline's incidents may be sent to an LLM now, else the reason the report shows.
        A pipeline on a connection follows that connection's consent; one without follows
        LLM_CONSENT_WITHOUT_CONNECTION. Read at each request, so a withdrawal applies at once."""
        if registration.connection_id is None:
            return None if self.settings.llm_consent_without_connection else NO_CONSENT_WITHOUT_CONNECTION
        return None if self.store.llm_consent(registration.connection_id) else NO_CONSENT_CONNECTION

    # ------------------------------------------------------------------ airflow

    def _airflow(self, e: dict[str, str], read_http: httpx.Client | None,
                 write_http: httpx.Client | None) -> tuple[PipelineAdapter, RemediationExecutor | None] | None:
        base_url = e.get("AIRFLOW_API_BASE_URL", "")
        version = e.get("AIRFLOW_API_VERSION") or "v1"
        if read_http is None and not base_url and self.settings.demo_mode:
            from fastapi.testclient import TestClient

            from demo.fake_airflow.app import create_app
            from demo.fake_airflow.state import load_scenario

            state = self.fake_airflow_state or load_scenario(e.get("FAKE_AIRFLOW_SCENARIO") or "hero_transient_network")
            state.sim_clock = self.clock
            self.fake_airflow_state = state
            app = create_app(state)
            read_http = TestClient(app, base_url="http://fake-airflow")
            write_http = TestClient(app, base_url="http://fake-airflow")
            base_url = "http://fake-airflow"
            self.fake_airflow = True
            self.fake_read_http, self.fake_write_http = read_http, write_http
            _log.warning("fake_airflow_in_process", extra={"label": FAKE_AIRFLOW_LABEL})
        if read_http is None and not base_url:
            return None
        if read_http is not None and self.fake_airflow_state is not None:
            self.fake_airflow = True
            self.fake_read_http, self.fake_write_http = read_http, write_http
        read_config = AirflowReadConfig(base_url=base_url or "http://airflow", api_version=version,
                                        username=e.get("AIRFLOW_READ_USERNAME") or None,
                                        password=e.get("AIRFLOW_READ_PASSWORD") or None,
                                        token=e.get("AIRFLOW_READ_TOKEN") or None,
                                        max_log_bytes=self.settings.max_log_bytes)
        adapter = AirflowAdapter(AirflowReadClient(read_config, http=read_http), demo=self.fake_airflow,
                                 max_log_bytes=self.settings.max_evidence_bytes, clock=self.clock)
        write_config = AirflowActionConfig.from_env(e).model_copy(update={"base_url": base_url, "api_version": version})
        backend: RemediationExecutor | None = None
        live = self.settings.healing_execution_mode.value == "LIVE"
        if not live and (write_http is not None or self.settings.airflow_write_credentials_present):
            # SPEC B5: never in LIVE. A pipeline without a connection has no executor there (NOT_APPLICABLE).
            backend = build_airflow_executor(write_config, http=write_http)
        return adapter, backend

    # ------------------------------------------------------------------ helpers

    def orchestrator(self, platform: str) -> HealingOrchestrator | None:
        return self.orchestrators.get(platform)

    def orchestrator_for_registration(self, registration: PipelineRegistration) -> HealingOrchestrator | None:
        """The pipeline's own connection (Connect a platform) if it has one, else the platform default."""
        if registration.connection_id:
            return self.connections.runtime(registration.connection_id).orchestrator
        return self.orchestrators.get(registration.platform)

    def airflow_web_target(self, registration: PipelineRegistration) -> tuple[str, str] | None:
        """(browser address, API version) of the pipeline's Airflow for links (Phase 2.4), or None when there is
        no Airflow web UI to link to: another platform, or FAKE AIRFLOW (DEMO)."""
        if registration.platform != "airflow":
            return None
        if registration.connection_id:
            return self.connections.web_target(registration.connection_id)
        if self.fake_airflow:
            return None
        try:
            return check_web_url(self.env.get("AIRFLOW_API_BASE_URL", "")), self.env.get("AIRFLOW_API_VERSION") or "v1"
        except UnsafeUrlError:
            return None

    def orchestrator_for_incident(self, incident_id: str) -> HealingOrchestrator:
        orchestrator = self.orchestrator_for_registration(self.store.get_incident(incident_id).registration)
        if orchestrator is None:
            raise StoreError(f"platform of incident {incident_id} is not configured")
        return orchestrator

    def connection_deleted(self, incident_id: str) -> bool:
        """The incident's pipeline came from a connection that was deleted (SPEC Part X)."""
        connection_id = self.store.get_incident(incident_id).registration.connection_id
        return connection_id is not None and self.connections.repo.get(connection_id) is None

    def close_incident(self, incident_id: str, principal: Principal | None, note: str) -> IncidentState:
        """POST /incidents/{id}/manual-close. A deleted connection's incident can still be closed (SPEC Part X): closing
        only records the close and moves the state, so any orchestrator's lifecycle does it (the store and audit are
        shared, as for the halt); nothing is sent to any Airflow."""
        if self.connection_deleted(incident_id):
            return next(iter(self.orchestrators.values())).manual_close(incident_id, principal, note)
        return self.orchestrator_for_incident(incident_id).manual_close(incident_id, principal, note)

    def all_orchestrators(self) -> list[HealingOrchestrator]:
        return [*self.orchestrators.values(), *(r.orchestrator for r in self.connections.runtimes())]

    def banners(self) -> Banners:
        return Banners(llm_mode=self.provider.mode, demo_mode=self.settings.demo_mode,
                       dry_run=self.settings.healing_execution_mode.value == "DRY_RUN",
                       fake_airflow=self.fake_airflow, healing_enabled=self.settings.healing_enabled,
                       execution_mode=self.settings.healing_execution_mode.value,
                       auth_provider=self.settings.auth_provider.value, halted=self.store.is_halted(),
                       demo_clock=isinstance(self.clock, DemoClock))

    def rebuild_index(self) -> None:
        """Re-create the in-memory dedup index from persisted incidents after a restart."""
        for record in self.store.list_incidents():
            report = self.repo.latest_report(record.incident_id)
            symptoms = {c.claim_id.removeprefix("c-symptom-") for c in (report.downstream_symptoms if report else [])}
            self.index.register(record.incident_id, record.event, record.event.failure_time or self.clock(), symptoms)
