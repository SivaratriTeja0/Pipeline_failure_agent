"""Which env: credential references are allowed (SPEC B4 "Credential references", I26).

A connection credential may be written as ``env:NAME``: the server then reads the value from its own environment.
That is only safe for names the operator chose for Airflow credentials, so references are allowed only from two
purpose-split lists, and a server setting can never be referenced:

- CREDENTIAL_ENV_READ_NAMES and CREDENTIAL_ENV_WRITE_NAMES: comma-separated exact names, or a prefix of at least
  4 characters followed by ``_*``. Both are empty by default, so every reference is refused until listed.
- Always refused, whatever the lists say: every setting the server reads (SERVER_SETTINGS), every name beginning
  with one of REFUSED_PREFIXES, and DEMO_ names outside DEMO_MODE.
- A list entry that is malformed, is or could match a refused name, or a name both lists match, is refused at
  startup.

This module only decides. Messages name the variable, never its value.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum

READ_LIST = "CREDENTIAL_ENV_READ_NAMES"
WRITE_LIST = "CREDENTIAL_ENV_WRITE_NAMES"
REFUSED_PREFIXES = ("AIRFLOW_", "NOTIFY_", "LLM_", "ANTHROPIC_", "OPENAI_", "SECRETS_", "WEBHOOK_", "DATABASE_",
                    "AUTH_", "CREDENTIAL_")
DEMO_PREFIX = "DEMO_"
MIN_PREFIX = 4

# Every environment variable the server reads as its own configuration (SPEC B5 and the settings added since).
# tests/security/test_credential_references.py scans the code and fails if a name read there is missing.
SERVER_SETTINGS = frozenset({
    "DEMO_MODE", "AUTH_PROVIDER", "HEALING_ENABLED", "HEALING_EXECUTION_MODE", "MAX_HEALING_CYCLES",
    "APPROVAL_TTL_MINUTES", "HIGH_RISK_APPROVALS", "MAX_TASKS_CLEARED", "MAX_ACTIONS_PER_DAG_PER_HOUR",
    "VERIFY_POLL_SECONDS", "VERIFY_TIMEOUT_SECONDS", "RECONCILE_ATTEMPTS", "RECONCILE_INTERVAL_SECONDS",
    "AIRFLOW_API_BASE_URL", "AIRFLOW_API_VERSION", "AIRFLOW_ALLOWED_HOSTS",
    "AIRFLOW_READ_USERNAME", "AIRFLOW_READ_PASSWORD", "AIRFLOW_READ_TOKEN",
    "AIRFLOW_WRITE_USERNAME", "AIRFLOW_WRITE_PASSWORD", "AIRFLOW_WRITE_TOKEN",
    "LLM_PROVIDER", "ALLOW_LIVE_LLM", "LLM_MAX_CALLS", "LLM_MAX_COST_USD", "LLM_PRICE_INPUT_PER_MTOK",
    "LLM_PRICE_OUTPUT_PER_MTOK", "LLM_MAX_OUTPUT_TOKENS",
    "ANTHROPIC_API_KEY", "ANTHROPIC_MODEL", "ANTHROPIC_FALLBACKS", "OPENAI_API_KEY", "OPENAI_MODEL",
    "WEBHOOK_SECRET", "DATABASE_URL", "SECRETS_ENCRYPTION_KEY",
    "MAX_LOG_BYTES", "MAX_EVIDENCE_BYTES", "MAX_LLM_INPUT_TOKENS",
    "IDEMPOTENCY_DECLARATION_DAYS", "CHECK_DECLARATION_DAYS", "SEND_CODE_EXCERPT_TO_LLM", "SESSION_TTL_MINUTES",
    "LOGIN_ATTEMPTS_PER_MINUTE", "FAILED_RUNS_PER_MINUTE", "POLLER_ENABLED", "POLL_INTERVAL_SECONDS",
    "POLL_LOOKBACK_HOURS", "POLL_MAX_NEW_RUNS", "AUTO_REGISTER_PIPELINES", "AUTO_REGISTER_MINUTES",
    "RECHECK_AUTO_MINUTES", "RECHECK_AUTO_FOR_MINUTES", "WAIT_RECHECK_MINUTES", "WAIT_RECHECK_FOR_HOURS", "FAKE_AIRFLOW_SCENARIO", "UI_BASE_URL", "TRIAGE_API_URL",
    "NOTIFY_SLACK_WEBHOOK_URL", "NOTIFY_SMTP_HOST", "NOTIFY_SMTP_PORT", "NOTIFY_SMTP_USERNAME",
    "NOTIFY_SMTP_PASSWORD", "NOTIFY_EMAIL_FROM", "NOTIFY_EMAIL_TO",
    READ_LIST, WRITE_LIST, "WRITE_CHECKS_PER_HOUR", "WRITE_CHECK_MAX_AGE_HOURS", "DEPLOYMENT_CUSTOMER_ID",
    "HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR", "CONNECT_CHECK_REQUEST_TIMEOUT_SECONDS",
    "CONNECT_CHECK_DEADLINE_SECONDS", "CONNECT_CHECKS_PER_PRINCIPAL_PER_10_MINUTES",
    "CONNECTION_TESTS_PER_CONNECTION_PER_HOUR", "CONNECT_CHECKS_PER_HOUR", "CONNECT_CHECKS_PER_HOST_PER_HOUR",
    "TRUSTED_PROXIES", "LLM_CONSENT_WITHOUT_CONNECTION", "RETENTION_DAYS",  # Part M; B3; Part X
    "TRUSTED_UI_SERVERS", "FAILED_SIGN_INS_PER_MINUTE",  # Part M, sign-ins through the UI
})

_NAME = re.compile(r"[A-Z_][A-Z0-9_]{0,127}")  # used with fullmatch: ASCII upper case only, no trailing newline
_PREFIX_ENTRY = re.compile(rf"([A-Z][A-Z0-9_]{{{MIN_PREFIX - 1},126}})_\*")  # used with fullmatch


class CredentialPurpose(str, Enum):
    READ = "read"
    WRITE = "write"


class CredentialReferenceError(ValueError):
    """A reference or a list entry is not allowed. The message names variables, never values. ``operator`` is true
    when only the server's operator can change the outcome (a name the lists could allow)."""

    def __init__(self, message: str, operator: bool = False) -> None:
        super().__init__(message)
        self.operator = operator


@dataclass(frozen=True)
class _Entry:
    exact: str | None = None
    prefix: str | None = None  # includes the trailing underscore, e.g. "KIT_READ_"

    def matches(self, name: str) -> bool:
        return name == self.exact if self.exact is not None else name.startswith(self.prefix or "\0")

    def overlaps(self, other: "_Entry") -> bool:
        if self.exact is not None:
            return other.matches(self.exact)
        if other.exact is not None:
            return self.matches(other.exact)
        a, b = self.prefix or "", other.prefix or ""
        return a.startswith(b) or b.startswith(a)

    @property
    def text(self) -> str:
        return self.exact if self.exact is not None else f"{self.prefix}*"


def _parse(raw: str, setting: str) -> tuple[_Entry, ...]:
    entries = []
    for item in (part.strip() for part in (raw or "").split(",")):
        if not item:
            continue
        if "*" not in item:
            if not _NAME.fullmatch(item):
                raise CredentialReferenceError(f"{setting}: {item!r} is not a variable name")
            entries.append(_Entry(exact=item))
            continue
        match = _PREFIX_ENTRY.fullmatch(item)
        if not match:
            raise CredentialReferenceError(
                f"{setting}: {item!r} is not allowed; use exact names, or a prefix of at least {MIN_PREFIX} "
                "characters followed by _* (for example KIT_READ_*); a bare * is never allowed")
        entries.append(_Entry(prefix=match.group(1) + "_"))
    return tuple(entries)


def _refused_by_name(name: str, demo_mode: bool) -> str | None:
    if name in SERVER_SETTINGS:
        return f"env:{name} is a server setting and can never be used as a credential reference"
    for prefix in REFUSED_PREFIXES:
        if name.startswith(prefix):
            return f"env:{name} begins with {prefix}, which is reserved for server settings"
    if not demo_mode and name.startswith(DEMO_PREFIX):
        return f"env:{name}: DEMO_ names may be referenced only in DEMO_MODE"
    return None


def _entry_refusal(entry: _Entry, demo_mode: bool) -> str | None:
    if entry.exact is not None:
        return _refused_by_name(entry.exact, demo_mode)
    prefix = entry.prefix or ""
    reserved = REFUSED_PREFIXES + (() if demo_mode else (DEMO_PREFIX,))
    for refused in reserved:
        if prefix.startswith(refused) or refused.startswith(prefix):
            return f"{entry.text} could match names beginning with {refused}, which are reserved"
    clash = sorted(s for s in SERVER_SETTINGS if s.startswith(prefix))
    if clash:
        return f"{entry.text} could match the server setting {clash[0]}"
    return None


@dataclass(frozen=True)
class ReferencePolicy:
    read_entries: tuple[_Entry, ...] = ()
    write_entries: tuple[_Entry, ...] = ()
    demo_mode: bool = False

    @classmethod
    def from_env(cls, env: Mapping[str, str], *, demo_mode: bool) -> "ReferencePolicy":
        """Parse and validate both lists. Raises CredentialReferenceError naming the setting at fault."""
        read = _parse(env.get(READ_LIST, ""), READ_LIST)
        write = _parse(env.get(WRITE_LIST, ""), WRITE_LIST)
        for setting, entries in ((READ_LIST, read), (WRITE_LIST, write)):
            for entry in entries:
                reason = _entry_refusal(entry, demo_mode)
                if reason:
                    raise CredentialReferenceError(f"{setting}: {reason}")
        for r in read:
            for w in write:
                if r.overlaps(w):
                    raise CredentialReferenceError(
                        f"{READ_LIST} entry {r.text} and {WRITE_LIST} entry {w.text} both match the same names; "
                        "read and write references must be separate")
        return cls(read_entries=read, write_entries=write, demo_mode=demo_mode)

    def refusal_reason(self, name: str) -> str | None:
        """Why this name can never be referenced, or None when only the lists decide."""
        return _refused_by_name(name, self.demo_mode)

    def check(self, name: str, purpose: CredentialPurpose) -> None:
        """Raise CredentialReferenceError unless env:NAME may be used for this purpose."""
        if not _NAME.fullmatch(name):
            raise CredentialReferenceError("environment reference must look like env:VARIABLE_NAME")
        reason = self.refusal_reason(name)
        if reason:
            raise CredentialReferenceError(reason)
        entries = self.read_entries if purpose is CredentialPurpose.READ else self.write_entries
        if not any(e.matches(name) for e in entries):
            setting = READ_LIST if purpose is CredentialPurpose.READ else WRITE_LIST
            raise CredentialReferenceError(
                f"env:{name} is not allowed for {purpose.value} credentials (not listed in {setting})", operator=True)

    def matched_names(self, env: Mapping[str, str]) -> dict[str, list[str]]:
        """The names of variables currently set that each list matches (names only, for the startup log)."""
        def names(entries: tuple[_Entry, ...]) -> list[str]:
            return sorted(n for n in env if any(e.matches(n) for e in entries) and self.refusal_reason(n) is None)
        return {"read": names(self.read_entries), "write": names(self.write_entries)}
