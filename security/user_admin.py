"""User management (SPEC Part O, L5, A8, I27): the rules the API and the CLI share.

- The first admin is created only by the CLI, and only while no enabled HUMAN ADMIN exists.
- An ADMIN creates HUMAN principals (SERVICE principals come only from the CLI), changes roles, disables, enables
  and resets passwords. Create and reset return a one-time password, once; it must be changed at the next sign-in.
- Disabling ends every session and voids the bearer token at once; re-enabling revives neither.
- The last enabled HUMAN ADMIN cannot be disabled or lose ADMIN; an ADMIN cannot change their own roles or disable
  themselves. A refusal changes nothing and records nothing.
- Who acted comes from the caller (the auth layer, or OPERATOR_CLI), never from a request body. Every change is
  audited, never with a password, token, hash or one-time value. Nothing deletes a principal.
"""

import secrets
from collections.abc import Callable
from typing import Any

from core.models.auth import Principal
from core.models.enums import AuditEventType, PrincipalType, Role
from security.auth import (
    OPERATOR_CLI,
    PasswordLogin,
    PrincipalStore,
    create_principal,
)

ONE_TIME_PASSWORD_BYTES = 18  # 24 URL-safe characters, above MIN_PASSWORD_LENGTH

# record(event, principal_id, by, actor, change): writes one audit event; ``change`` never holds a secret.
AuditRecorder = Callable[[AuditEventType, str, str, str, dict[str, Any]], None]


class UserAdminError(ValueError):
    """A refused change. ``status`` is the HTTP status the API returns; nothing was changed or recorded."""

    def __init__(self, message: str, status: int = 409) -> None:
        super().__init__(message)
        self.status = status


def _sorted(roles: frozenset[Role]) -> list[str]:
    return sorted(r.value for r in roles)


class UserAdmin:
    def __init__(self, store: PrincipalStore, login: PasswordLogin, record: AuditRecorder) -> None:
        self._store = store
        self._login = login
        self._record = record

    # ------------------------------------------------------------------ reads

    def enabled_human_admins(self) -> list[str]:
        found = []
        for principal_id in self._store.ids():
            stored = self._store.find_by_id(principal_id)
            if (stored is not None and not stored.disabled
                    and stored.principal.principal_type is PrincipalType.HUMAN
                    and Role.ADMIN in stored.principal.roles):
                found.append(principal_id)
        return found

    def listing(self) -> list[dict[str, Any]]:
        rows = []
        for principal_id in self._store.ids():
            stored = self._store.find_by_id(principal_id)
            if stored is None:
                continue
            grants = self._store.grants(principal_id)
            rows.append({"principal_id": principal_id, "principal_type": stored.principal.principal_type.value,
                         "roles": _sorted(stored.principal.roles), "enabled": not stored.disabled,
                         "created_by": grants.created_by,
                         "role_granted_by": {r.value: grants.granted(r) for r in sorted(
                             stored.principal.roles, key=lambda r: r.value)}})
        return rows

    # ------------------------------------------------------------------ the first admin (CLI)

    def bootstrap_admin(self, principal_id: str, password: str) -> Principal:
        if self.enabled_human_admins():
            raise UserAdminError("refused: an enabled HUMAN ADMIN already exists; that ADMIN creates other "
                                 "principals on the Users page. Nothing was changed.")
        principal, _token = create_principal(self._store, principal_id, PrincipalType.HUMAN,
                                             frozenset({Role.ADMIN}))  # the bearer token is never shown
        self._login.set_password(principal_id, password)
        self._record(AuditEventType.PRINCIPAL_CREATED, principal_id, OPERATOR_CLI, "SYSTEM",
                     {"principal_type": PrincipalType.HUMAN.value, "roles": ["ADMIN"], "first_admin": True,
                      "password": "set by the operator at a prompt"})
        return principal

    # ------------------------------------------------------------------ changes

    def create(self, by: Principal, principal_id: str, roles: frozenset[Role]) -> tuple[Principal, str]:
        """A HUMAN principal with a one-time password, returned once."""
        if self._store.find_by_id(principal_id) is not None:
            raise UserAdminError(f"a principal named {principal_id} already exists")
        if not roles:
            raise UserAdminError("give at least one role", status=422)
        principal, _token = create_principal(self._store, principal_id, PrincipalType.HUMAN, roles,
                                             created_by=by.principal_id)  # the bearer token is never shown
        one_time = secrets.token_urlsafe(ONE_TIME_PASSWORD_BYTES)
        self._login.set_password(principal_id, one_time, must_change=True)
        self._record(AuditEventType.PRINCIPAL_CREATED, principal_id, by.principal_id, by.audit_actor,
                     {"principal_type": PrincipalType.HUMAN.value, "roles": _sorted(roles),
                      "password": "one-time, must be changed at the next sign-in"})
        return principal, one_time

    def set_roles(self, by: Principal | None, principal_id: str, roles: frozenset[Role]) -> None:
        """``by`` None is the operator (CLI)."""
        stored = self._existing(principal_id)
        if by is not None and by.principal_id == principal_id:
            raise UserAdminError("you cannot change your own roles: another ADMIN must do it")
        if not roles:
            raise UserAdminError("give at least one role (disable the principal instead)", status=422)
        old = stored.principal.roles
        if Role.ADMIN in old and Role.ADMIN not in roles:
            self._refuse_last_admin(principal_id, "lose ADMIN")
        who = OPERATOR_CLI if by is None else by.principal_id
        self._store.update(principal_id, roles=roles, by=who)
        self._record(AuditEventType.PRINCIPAL_ROLES_CHANGED, principal_id, who,
                     "SYSTEM" if by is None else by.audit_actor,
                     {"added": _sorted(roles - old), "removed": _sorted(old - roles), "roles": _sorted(roles)})

    def disable(self, by: Principal | None, principal_id: str) -> None:
        self._existing(principal_id)
        if by is not None and by.principal_id == principal_id:
            raise UserAdminError("you cannot disable yourself: another ADMIN must do it")
        self._refuse_last_admin(principal_id, "be disabled")
        who = OPERATOR_CLI if by is None else by.principal_id
        self._store.update(principal_id, disabled=True, by=who)  # also voids the bearer token
        self._login.end_sessions(principal_id)
        self._record(AuditEventType.PRINCIPAL_DISABLED, principal_id, who, "SYSTEM" if by is None else by.audit_actor,
                     {"sessions_ended": True, "token_voided": True})

    def enable(self, by: Principal | None, principal_id: str) -> None:
        self._existing(principal_id)
        who = OPERATOR_CLI if by is None else by.principal_id
        self._store.update(principal_id, disabled=False, by=who)
        self._record(AuditEventType.PRINCIPAL_ENABLED, principal_id, who, "SYSTEM" if by is None else by.audit_actor,
                     {"note": "earlier sessions and tokens stay void; the principal signs in again"})

    def reset_password(self, by: Principal, principal_id: str) -> str:
        stored = self._existing(principal_id)
        if stored.principal.principal_type is not PrincipalType.HUMAN:
            raise UserAdminError("SERVICE principals have no password: they use API tokens from the CLI", status=422)
        one_time = secrets.token_urlsafe(ONE_TIME_PASSWORD_BYTES)
        self._login.set_password(principal_id, one_time, must_change=True)  # also ends the principal's sessions
        self._record(AuditEventType.PASSWORD_RESET, principal_id, by.principal_id, by.audit_actor,
                     {"password": "one-time, must be changed at the next sign-in", "sessions_ended": True})
        return one_time

    # ------------------------------------------------------------------ helpers

    def _existing(self, principal_id: str):
        stored = self._store.find_by_id(principal_id)
        if stored is None:
            raise UserAdminError(f"unknown principal {principal_id}", status=404)
        return stored

    def _refuse_last_admin(self, principal_id: str, what: str) -> None:
        if self.enabled_human_admins() == [principal_id]:
            raise UserAdminError(f"refused: {principal_id} is the last enabled HUMAN ADMIN and cannot {what}. "
                                 "Give another HUMAN principal ADMIN first.")
