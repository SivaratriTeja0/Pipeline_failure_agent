"""Customer-owned write access in LIVE (SPEC A8, B4, B5, C10, L5-L8; invariant I26).

In LIVE a plan may be approved, and passes policy (L6), the live re-check (L7) and the pre-dispatch check (L8), only
through the write credentials a HUMAN ADMIN of the customer saved for the plan's own Airflow connection, and only
while all of these hold:

- the pipeline belongs to that connection at diagnosis and now;
- the connection has write credentials, and its current credential version is the one recorded in the approval;
- the write-access check is verified for that version, fingerprint and LIVE mode, within WRITE_CHECK_MAX_AGE_HOURS;
- the credentials resolve now, and their keyed fingerprint equals the one recorded in the approval.

The connection side (api.connections) implements ``WriteAccess``; this module holds the data and the rules, and
never sees a credential. A fingerprint is compared here and never shown, logged or returned: ``CredentialBinding``
leaves it out of its repr, and every reason names what changed, never a value.
"""

from collections.abc import Iterable
from datetime import datetime, timedelta
from typing import Literal, Protocol

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from actions.policy.engine import Check
from core.config import ExecutionMode, Settings
from core.models.remediation import ApprovalRecord

FINGERPRINT_PATTERN = r"^[a-f0-9]{64}$"

NO_WRITE_ACCESS = "no write access saved for this connection"
NOT_VERIFIED = "write access not verified for the current credentials: use Test write access"
CREDENTIALS_CHANGED = "Airflow credentials changed"
VALUE_CHANGED = "credential value changed"
OTHER_CONNECTION = "the pipeline is now on another connection; diagnose the run again"
NO_CONNECTION = ("this pipeline was not imported through Connect Airflow: in LIVE, healing runs only with the write "
                 "access a customer ADMIN saved for the pipeline's own connection (SPEC B5)")


class WriteAccessUnavailable(RuntimeError):
    """The connection's write access cannot be used now. The message is safe to show (never a credential)."""


class CredentialBinding(BaseModel):
    """What an approval is bound to: the connection, its credential version and the credentials' fingerprint."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    connection_id: str
    credential_version: int = Field(ge=0)
    fingerprint: str = Field(pattern=FINGERPRINT_PATTERN, repr=False)


class WriteCheckRecord(BaseModel):
    """The last write-access check of a connection (SPEC B4), stored server-side only. ``fingerprint`` is never
    returned by the API."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["verified", "refused", "not_verified"]
    detail: str
    credential_version: int = Field(ge=0)
    fingerprint: str | None = Field(default=None, pattern=FINGERPRINT_PATTERN, repr=False)
    mode: Literal["DRY_RUN", "LIVE"]
    checked_at: AwareDatetime


class WriteAccessView(BaseModel):
    """The connection's write access as it is now: the binding when the credentials resolve, and every reason it
    cannot be used (empty when it is usable)."""

    binding: CredentialBinding | None = None
    problems: list[str] = Field(default_factory=list)


class WriteAccess(Protocol):
    """One connection's write access, implemented by the API layer (api.connections)."""

    connection_id: str

    def inspect(self, *, probe: bool) -> WriteAccessView:
        """Resolve and fingerprint the write credentials now and evaluate the write-access check. ``probe`` also
        reads Airflow once (GET, read client) to report an unreachable Airflow."""

    def credentials_rejected(self, status: int) -> None:
        """Airflow answered 401 or 403 to the executor's pre-flight dry-run: write access is no longer verified."""


def write_access_status(record: WriteCheckRecord | None, *, credential_version: int, fingerprint: str | None,
                        mode: ExecutionMode, now: datetime, max_age_hours: int) -> tuple[str, str]:
    """("verified", detail) only while the check succeeded for this credential version and fingerprint, in LIVE,
    less than ``max_age_hours`` ago, and the server is in LIVE now; otherwise ("not_verified", the reason)."""
    if record is None:
        return "not_verified", "write access has not been checked: use Test write access"
    if record.status != "verified":
        return "not_verified", record.detail
    if record.credential_version != credential_version:
        return "not_verified", "the credentials changed since the check: use Test write access"
    if fingerprint is None or record.fingerprint != fingerprint:
        return "not_verified", "the credential value changed since the check: use Test write access"
    if record.mode != ExecutionMode.LIVE.value:
        return "not_verified", "checked in DRY_RUN, where nothing but GET is sent: use Test write access in LIVE"
    if mode is not ExecutionMode.LIVE:
        return "not_verified", "not verified in DRY_RUN: in DRY_RUN nothing but GET is sent to Airflow"
    if now - record.checked_at >= timedelta(hours=max_age_hours):
        return "not_verified", (f"the last check is {max_age_hours} hours old or more (WRITE_CHECK_MAX_AGE_HOURS="
                                f"{max_age_hours}): use Test write access")
    return "verified", record.detail


def _binding_reasons(binding: CredentialBinding, approvals: Iterable[ApprovalRecord]) -> list[str]:
    reasons: list[str] = []
    for approval in approvals:
        if approval.connection_id != binding.connection_id:
            reasons.append(f"{CREDENTIALS_CHANGED}: approval {approval.approval_id} is not bound to this connection's "
                           "write access")
        elif approval.credential_version != binding.credential_version:
            reasons.append(f"{CREDENTIALS_CHANGED} since approval {approval.approval_id} (credential version "
                           f"{approval.credential_version} -> {binding.credential_version})")
        elif approval.credential_fingerprint != binding.fingerprint:
            reasons.append(f"{VALUE_CHANGED} since approval {approval.approval_id}")
    return list(dict.fromkeys(reasons))


def live_credential_problems(settings: Settings, write_access: WriteAccess | None, *,
                             diagnosis_connection: str | None, current_connection: str | None,
                             approvals: Iterable[ApprovalRecord] = (), probe: bool = True,
                             ) -> tuple[CredentialBinding | None, list[str]]:
    """SPEC B5 "Write credentials in LIVE": the binding as it is now and every reason the plan may not proceed.
    Outside LIVE: (None, []), nothing to check. Never raises: an error is a reason (Rule 7)."""
    if settings.healing_execution_mode is not ExecutionMode.LIVE:
        return None, []
    if diagnosis_connection is None or write_access is None:
        return None, [NO_CONNECTION if diagnosis_connection is None else NO_WRITE_ACCESS]
    problems: list[str] = []
    if current_connection != diagnosis_connection or write_access.connection_id != diagnosis_connection:
        problems.append(OTHER_CONNECTION)
    try:
        view = write_access.inspect(probe=probe)
    except Exception as exc:  # noqa: BLE001 - fail closed with the type only; a message could carry a value
        return None, [*problems, f"write access could not be checked ({type(exc).__name__})"]
    if view.binding is not None:
        problems += _binding_reasons(view.binding, approvals)
    problems += view.problems
    return view.binding, list(dict.fromkeys(problems))


def credential_checks(settings: Settings, write_access: WriteAccess | None, *, diagnosis_connection: str | None,
                      current_connection: str | None, approvals: Iterable[ApprovalRecord],
                      probe: bool = True) -> list[Check]:
    """The same rule as a policy / live re-check entry (empty outside LIVE)."""
    if settings.healing_execution_mode is not ExecutionMode.LIVE:
        return []
    _, problems = live_credential_problems(settings, write_access, diagnosis_connection=diagnosis_connection,
                                           current_connection=current_connection, approvals=approvals, probe=probe)
    return [Check(name="write_credentials", passed=not problems, detail="; ".join(problems))]
