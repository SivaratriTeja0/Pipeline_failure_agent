"""Application settings (spec B5) with fail-fast startup validation.

Defaults are the safe values from Rule 6: healing disabled, DRY_RUN, demo mode.
"""

import os
from collections.abc import Mapping
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field

from core.trusted_proxies import overlapping, parse_trusted_proxies


class ConfigurationError(RuntimeError):
    """Raised when the configuration is unsafe or inconsistent. Startup must abort."""


class ExecutionMode(str, Enum):
    DRY_RUN = "DRY_RUN"
    LIVE = "LIVE"


class LLMProviderName(str, Enum):
    AUTO = "auto"            # Anthropic if ANTHROPIC_API_KEY is set, else OpenAI if OPENAI_API_KEY, else MOCK
    ANTHROPIC = "anthropic"
    OPENAI = "openai"


class AuthProviderName(str, Enum):
    DEMO = "demo"
    TOKEN = "token"


def _bool(raw: str | None, default: bool) -> bool:
    if raw is None or raw.strip() == "":
        return default
    value = raw.strip().lower()
    if value in {"1", "true", "yes", "on"}:
        return True
    if value in {"0", "false", "no", "off"}:
        return False
    raise ConfigurationError(f"invalid boolean value: {raw!r}")


def _trusted_proxies(raw: str | None, name: str = "TRUSTED_PROXIES") -> tuple[str, ...]:
    """SPEC Part M: refuse a malformed entry, a wildcard and any catch-all range at startup."""
    try:
        return tuple(str(network) for network in parse_trusted_proxies(raw))
    except ValueError as exc:
        raise ConfigurationError(f"{name}: {exc}") from None


def _trusted_ui_servers(raw: str | None, proxies: tuple[str, ...]) -> tuple[str, ...]:
    """SPEC Part M: the same refusals as TRUSTED_PROXIES, and no entry may overlap an entry of TRUSTED_PROXIES."""
    servers = _trusted_proxies(raw, "TRUSTED_UI_SERVERS")
    shared = overlapping(parse_trusted_proxies(",".join(servers)), parse_trusted_proxies(",".join(proxies)))
    if shared:
        raise ConfigurationError("TRUSTED_UI_SERVERS and TRUSTED_PROXIES overlap ("
                                 + "; ".join(f"{a} and {b}" for a, b in shared)
                                 + "): an address is either the agent's UI server or a reverse proxy, never both")
    return servers


def _positive_float(raw: str | None, name: str) -> float | None:
    if raw is None or raw.strip() == "":
        return None
    try:
        value = float(raw)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be a number") from exc
    if not value > 0 or value != value or value == float("inf"):
        raise ConfigurationError(f"{name} must be a positive number")
    return value


def _int(raw: str | None, default: int, name: str) -> int:
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be an integer, got {raw!r}") from exc


def _non_negative_int(raw: str | None, default: int, name: str) -> int:
    value = _int(raw, default, name)
    if value < 0:
        raise ConfigurationError(f"{name} must be 0 or a positive integer, got {value}")
    return value


def _positive_int(raw: str | None, name: str) -> int | None:
    if raw is None or raw.strip() == "":
        return None
    value = _int(raw, 0, name)
    if value <= 0:
        raise ConfigurationError(f"{name} must be a positive integer")
    return value


def _secrets_key_problem(raw: str | None) -> str:
    from security.secret_store import key_problem

    return key_problem(raw)


class Settings(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    demo_mode: bool = True
    auth_provider: AuthProviderName = AuthProviderName.DEMO
    healing_enabled: bool = False
    healing_execution_mode: ExecutionMode = ExecutionMode.DRY_RUN
    max_healing_cycles: int = Field(default=2, ge=1)
    approval_ttl_minutes: int = Field(default=60, ge=1)
    idempotency_declaration_days: int = Field(default=90, ge=1)  # SPEC F1: owner declarations expire after this
    check_declaration_days: int = Field(default=90, ge=1)  # SPEC L9a: declared check tasks expire after this
    retention_days: int = Field(default=180, ge=0)  # SPEC Part X: closed incidents' text kept this long; 0 = never
    # SPEC Z4.1: read-only re-checks while a rerun waits for its cause to clear (0 = no automatic sweep), and how long
    # an incident may wait before a person is asked to decide
    wait_recheck_minutes: int = Field(default=10, ge=0)
    wait_recheck_for_hours: int = Field(default=24, ge=1)
    # SPEC Z11: automatic registration (every answer unknown, healing off) and the read-only failure poller
    auto_register_pipelines: bool = True
    auto_register_minutes: int = Field(default=60, ge=0)
    poller_enabled: bool = True
    poll_interval_seconds: int = Field(default=60, ge=1)
    poll_lookback_hours: int = Field(default=24, ge=1)
    poll_max_new_runs: int = Field(default=20, ge=1)
    send_code_excerpt_to_llm: bool = False  # SPEC Part H: the DAG-file excerpt reaches the model only when true
    session_ttl_minutes: int = Field(default=480, ge=1)  # password sign-in sessions
    high_risk_approvals: int = Field(default=2, ge=2)
    max_tasks_cleared: int = Field(default=25, ge=1)
    max_actions_per_dag_per_hour: int = Field(default=2, ge=1)
    verify_poll_seconds: int = Field(default=10, ge=1)
    verify_timeout_seconds: int = Field(default=600, ge=1)
    reconcile_attempts: int = Field(default=3, ge=1)
    reconcile_interval_seconds: int = Field(default=5, ge=0)
    airflow_api_base_url: str = ""
    airflow_api_version: str = ""
    airflow_write_credentials_present: bool = False
    airflow_write_credentials_present_any: bool = False  # any AIRFLOW_WRITE_* set, even alone (refused in LIVE)
    # SPEC B5: why SECRETS_ENCRYPTION_KEY cannot be used ("" when it is valid). LIVE needs a valid key: it encrypts
    # typed credentials and keys the credential fingerprint (B4).
    secrets_key_problem: str = "SECRETS_ENCRYPTION_KEY is not set"
    write_checks_per_hour: int = Field(default=6, ge=1)  # SPEC B4: write-access checks per connection per hour
    write_check_max_age_hours: int = Field(default=24, ge=1)  # SPEC B4: how long a verified check counts
    # SPEC Part Q: healing setup requests per pipeline per hour, across all principals (one per principal too)
    healing_setup_requests_per_pipeline_per_hour: int = Field(default=3, ge=1)
    # Connect a platform's read-credential check (Connect, read replacement, Test): timeouts and limits
    connect_check_request_timeout_seconds: float = Field(default=5.0, gt=0)
    connect_check_deadline_seconds: float = Field(default=12.0, gt=0)
    connect_checks_per_principal_per_10_minutes: int = Field(default=10, ge=1)
    connection_tests_per_connection_per_hour: int = Field(default=6, ge=1)
    connect_checks_per_host_per_hour: int = Field(default=20, ge=1)
    connect_checks_per_hour: int = Field(default=60, ge=1)
    # SPEC Part M: reverse proxies whose X-Forwarded-For is read (normalized CIDR strings; empty = header ignored)
    trusted_proxies: tuple[str, ...] = ()
    # SPEC Part M: the agent's own UI servers; each may forward exactly one address for a sign-in
    trusted_ui_servers: tuple[str, ...] = ()
    # SPEC Part M: failed sign-ins per minute from every client together; a brake on guessing, not availability
    failed_sign_ins_per_minute: int = Field(default=300, ge=1)
    # SPEC B3: may incidents of pipelines without an Airflow connection be sent to an LLM
    llm_consent_without_connection: bool = False
    anthropic_model: str = ""
    anthropic_api_key_present: bool = False
    llm_provider: LLMProviderName = LLMProviderName.AUTO
    openai_model: str = ""
    openai_api_key_present: bool = False
    # Phase 8, Y1: a real LLM is used only with ALLOW_LIVE_LLM=true, and then only under call/cost caps.
    allow_live_llm: bool = False
    llm_max_calls: int | None = Field(default=None, gt=0)
    llm_max_cost_usd: float | None = Field(default=None, gt=0)
    llm_price_input_per_mtok: float | None = Field(default=None, gt=0)
    llm_price_output_per_mtok: float | None = Field(default=None, gt=0)
    llm_max_output_tokens: int = Field(default=4000, gt=0)
    webhook_secret_present: bool = False
    database_url: str = "sqlite:///./triage.db"
    deployment_customer_id: str = ""  # SPEC A8: required outside DEMO_MODE; checked against the database at startup
    max_log_bytes: int = Field(default=200_000, ge=1)
    max_evidence_bytes: int = Field(default=50_000, ge=1)
    max_llm_input_tokens: int = Field(default=50_000, ge=1)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        e = dict(os.environ if env is None else env)
        try:
            auth = AuthProviderName((e.get("AUTH_PROVIDER") or "demo").strip().lower())
            mode = ExecutionMode((e.get("HEALING_EXECUTION_MODE") or "DRY_RUN").strip().upper())
            llm = LLMProviderName((e.get("LLM_PROVIDER") or "auto").strip().lower())
        except ValueError as exc:
            raise ConfigurationError(str(exc)) from exc
        write_present = bool(
            (e.get("AIRFLOW_WRITE_USERNAME") and e.get("AIRFLOW_WRITE_PASSWORD"))
            or e.get("AIRFLOW_WRITE_TOKEN")
        )
        return cls(
            demo_mode=_bool(e.get("DEMO_MODE"), True),
            auth_provider=auth,
            healing_enabled=_bool(e.get("HEALING_ENABLED"), False),
            healing_execution_mode=mode,
            max_healing_cycles=_int(e.get("MAX_HEALING_CYCLES"), 2, "MAX_HEALING_CYCLES"),
            approval_ttl_minutes=_int(e.get("APPROVAL_TTL_MINUTES"), 60, "APPROVAL_TTL_MINUTES"),
            idempotency_declaration_days=_int(e.get("IDEMPOTENCY_DECLARATION_DAYS"), 90,
                                              "IDEMPOTENCY_DECLARATION_DAYS"),
            check_declaration_days=_int(e.get("CHECK_DECLARATION_DAYS"), 90, "CHECK_DECLARATION_DAYS"),
            retention_days=_non_negative_int(e.get("RETENTION_DAYS"), 180, "RETENTION_DAYS"),
            wait_recheck_minutes=_non_negative_int(e.get("WAIT_RECHECK_MINUTES"), 10, "WAIT_RECHECK_MINUTES"),
            wait_recheck_for_hours=_positive_int(e.get("WAIT_RECHECK_FOR_HOURS"), "WAIT_RECHECK_FOR_HOURS") or 24,
            auto_register_pipelines=_bool(e.get("AUTO_REGISTER_PIPELINES"), True),
            auto_register_minutes=_non_negative_int(e.get("AUTO_REGISTER_MINUTES"), 60, "AUTO_REGISTER_MINUTES"),
            poller_enabled=_bool(e.get("POLLER_ENABLED"), True),
            poll_interval_seconds=_positive_int(e.get("POLL_INTERVAL_SECONDS"), "POLL_INTERVAL_SECONDS") or 60,
            poll_lookback_hours=_positive_int(e.get("POLL_LOOKBACK_HOURS"), "POLL_LOOKBACK_HOURS") or 24,
            poll_max_new_runs=_positive_int(e.get("POLL_MAX_NEW_RUNS"), "POLL_MAX_NEW_RUNS") or 20,
            send_code_excerpt_to_llm=_bool(e.get("SEND_CODE_EXCERPT_TO_LLM"), False),
            session_ttl_minutes=_int(e.get("SESSION_TTL_MINUTES"), 480, "SESSION_TTL_MINUTES"),
            high_risk_approvals=_int(e.get("HIGH_RISK_APPROVALS"), 2, "HIGH_RISK_APPROVALS"),
            max_tasks_cleared=_int(e.get("MAX_TASKS_CLEARED"), 25, "MAX_TASKS_CLEARED"),
            max_actions_per_dag_per_hour=_int(
                e.get("MAX_ACTIONS_PER_DAG_PER_HOUR"), 2, "MAX_ACTIONS_PER_DAG_PER_HOUR"
            ),
            verify_poll_seconds=_int(e.get("VERIFY_POLL_SECONDS"), 10, "VERIFY_POLL_SECONDS"),
            verify_timeout_seconds=_int(e.get("VERIFY_TIMEOUT_SECONDS"), 600, "VERIFY_TIMEOUT_SECONDS"),
            reconcile_attempts=_int(e.get("RECONCILE_ATTEMPTS"), 3, "RECONCILE_ATTEMPTS"),
            reconcile_interval_seconds=_int(
                e.get("RECONCILE_INTERVAL_SECONDS"), 5, "RECONCILE_INTERVAL_SECONDS"
            ),
            airflow_api_base_url=e.get("AIRFLOW_API_BASE_URL", ""),
            airflow_api_version=e.get("AIRFLOW_API_VERSION", ""),
            airflow_write_credentials_present=write_present,
            airflow_write_credentials_present_any=any(
                e.get(n) for n in ("AIRFLOW_WRITE_USERNAME", "AIRFLOW_WRITE_PASSWORD", "AIRFLOW_WRITE_TOKEN")),
            secrets_key_problem=_secrets_key_problem(e.get("SECRETS_ENCRYPTION_KEY")),
            write_checks_per_hour=_int(e.get("WRITE_CHECKS_PER_HOUR"), 6, "WRITE_CHECKS_PER_HOUR"),
            write_check_max_age_hours=_int(e.get("WRITE_CHECK_MAX_AGE_HOURS"), 24, "WRITE_CHECK_MAX_AGE_HOURS"),
            healing_setup_requests_per_pipeline_per_hour=_int(
                e.get("HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR"), 3,
                "HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR"),
            connect_check_request_timeout_seconds=_positive_float(
                e.get("CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS"), "CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS") or 5.0,
            connect_check_deadline_seconds=_positive_float(
                e.get("CONNECT_CHECK_DEADLINE_SECONDS"), "CONNECT_CHECK_DEADLINE_SECONDS") or 12.0,
            connect_checks_per_principal_per_10_minutes=_int(
                e.get("CONNECT_CHECKS_PER_PRINCIPAL_PER_10_MINUTES"), 10, "CONNECT_CHECKS_PER_PRINCIPAL_PER_10_MINUTES"),
            connection_tests_per_connection_per_hour=_int(
                e.get("CONNECTION_TESTS_PER_CONNECTION_PER_HOUR"), 6, "CONNECTION_TESTS_PER_CONNECTION_PER_HOUR"),
            connect_checks_per_host_per_hour=_int(
                e.get("CONNECT_CHECKS_PER_HOST_PER_HOUR"), 20, "CONNECT_CHECKS_PER_HOST_PER_HOUR"),
            connect_checks_per_hour=_int(e.get("CONNECT_CHECKS_PER_HOUR"), 60, "CONNECT_CHECKS_PER_HOUR"),
            trusted_proxies=(proxies := _trusted_proxies(e.get("TRUSTED_PROXIES"))),
            trusted_ui_servers=_trusted_ui_servers(e.get("TRUSTED_UI_SERVERS"), proxies),
            failed_sign_ins_per_minute=_int(e.get("FAILED_SIGN_INS_PER_MINUTE"), 300, "FAILED_SIGN_INS_PER_MINUTE"),
            llm_consent_without_connection=_bool(e.get("LLM_CONSENT_WITHOUT_CONNECTION"), False),
            anthropic_model=e.get("ANTHROPIC_MODEL", ""),
            anthropic_api_key_present=bool(e.get("ANTHROPIC_API_KEY")),
            llm_provider=llm,
            openai_model=e.get("OPENAI_MODEL", ""),
            openai_api_key_present=bool(e.get("OPENAI_API_KEY")),
            allow_live_llm=_bool(e.get("ALLOW_LIVE_LLM"), False),
            llm_max_calls=_positive_int(e.get("LLM_MAX_CALLS"), "LLM_MAX_CALLS"),
            llm_max_cost_usd=_positive_float(e.get("LLM_MAX_COST_USD"), "LLM_MAX_COST_USD"),
            llm_price_input_per_mtok=_positive_float(e.get("LLM_PRICE_INPUT_PER_MTOK"), "LLM_PRICE_INPUT_PER_MTOK"),
            llm_price_output_per_mtok=_positive_float(e.get("LLM_PRICE_OUTPUT_PER_MTOK"), "LLM_PRICE_OUTPUT_PER_MTOK"),
            llm_max_output_tokens=_int(e.get("LLM_MAX_OUTPUT_TOKENS"), 4000, "LLM_MAX_OUTPUT_TOKENS"),
            webhook_secret_present=bool(e.get("WEBHOOK_SECRET")),
            database_url=e.get("DATABASE_URL") or "sqlite:///./triage.db",
            deployment_customer_id=e.get("DEPLOYMENT_CUSTOMER_ID", ""),
            max_log_bytes=_int(e.get("MAX_LOG_BYTES"), 200_000, "MAX_LOG_BYTES"),
            max_evidence_bytes=_int(e.get("MAX_EVIDENCE_BYTES"), 50_000, "MAX_EVIDENCE_BYTES"),
            max_llm_input_tokens=_int(e.get("MAX_LLM_INPUT_TOKENS"), 50_000, "MAX_LLM_INPUT_TOKENS"),
        )

    @property
    def llm_key_present(self) -> bool:
        return self.anthropic_api_key_present or self.openai_api_key_present

    @property
    def llm_backend(self) -> str | None:
        """The real LLM in use ("anthropic" / "openai"), or None for the scripted MOCK.
        Without ALLOW_LIVE_LLM=true it is always None, whatever keys are present (Y1: explicit opt-in)."""
        if not self.allow_live_llm:
            return None
        if self.llm_provider is LLMProviderName.ANTHROPIC:
            return "anthropic" if self.anthropic_api_key_present else None
        if self.llm_provider is LLMProviderName.OPENAI:
            return "openai" if self.openai_api_key_present else None
        if self.anthropic_api_key_present:
            return "anthropic"
        return "openai" if self.openai_api_key_present else None

    @property
    def llm_mode_is_mock(self) -> bool:
        return self.llm_backend is None


def validate_startup(settings: Settings) -> None:
    """Fail fast on unsafe configuration combinations (spec B5, L5)."""
    if settings.auth_provider is AuthProviderName.DEMO and not settings.demo_mode:
        raise ConfigurationError("AUTH_PROVIDER=demo requires DEMO_MODE=true (fixed demo principals are not real identities)")
    if settings.llm_provider is LLMProviderName.ANTHROPIC and not settings.anthropic_api_key_present:
        raise ConfigurationError("LLM_PROVIDER=anthropic requires ANTHROPIC_API_KEY")
    if settings.llm_provider is LLMProviderName.OPENAI and not settings.openai_api_key_present:
        raise ConfigurationError("LLM_PROVIDER=openai requires OPENAI_API_KEY")
    if settings.llm_provider is not LLMProviderName.AUTO and not settings.allow_live_llm:
        raise ConfigurationError(f"LLM_PROVIDER={settings.llm_provider.value} requires ALLOW_LIVE_LLM=true "
                                 "(real LLM calls are billed; the default is the MOCK)")
    if settings.llm_backend is not None:
        missing = [name for name, value in (
            ("LLM_MAX_CALLS", settings.llm_max_calls), ("LLM_MAX_COST_USD", settings.llm_max_cost_usd),
            ("LLM_PRICE_INPUT_PER_MTOK", settings.llm_price_input_per_mtok),
            ("LLM_PRICE_OUTPUT_PER_MTOK", settings.llm_price_output_per_mtok)) if value is None]
        if missing:
            raise ConfigurationError("ALLOW_LIVE_LLM=true requires call and cost caps and prices: set "
                                     + ", ".join(missing))
    if settings.llm_backend == "openai" and not settings.openai_model.strip():
        raise ConfigurationError("the OpenAI provider requires OPENAI_MODEL (e.g. the model your account uses)")
    if settings.healing_execution_mode is ExecutionMode.LIVE:
        problems: list[str] = []
        if settings.auth_provider is AuthProviderName.DEMO:
            problems.append("AUTH_PROVIDER=demo is refused when HEALING_EXECUTION_MODE=LIVE")
        if not settings.healing_enabled:
            problems.append("LIVE requires HEALING_ENABLED=true")
        if settings.airflow_write_credentials_present_any:
            problems.append("LIVE is refused when any AIRFLOW_WRITE_* variable is set: in LIVE, write access comes "
                            "only from the write credentials a customer ADMIN saved for each Airflow connection "
                            "(SPEC B5); unset AIRFLOW_WRITE_USERNAME, AIRFLOW_WRITE_PASSWORD and AIRFLOW_WRITE_TOKEN")
        if settings.secrets_key_problem:
            problems.append(f"LIVE requires a valid SECRETS_ENCRYPTION_KEY (it encrypts typed credentials and keys "
                            f"the credential fingerprint): {settings.secrets_key_problem}")
        if settings.demo_mode:
            problems.append("LIVE requires DEMO_MODE=false")
        if problems:
            raise ConfigurationError("; ".join(problems))
