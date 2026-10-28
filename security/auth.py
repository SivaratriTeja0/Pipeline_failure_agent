"""Authentication (spec L5).

``AuthProvider.authenticate(request) -> Principal | None``. Identity comes only from the
authenticated request (headers), never from a request body.

- ``DemoAuthProvider``: fixed demo principals selected by the ``X-Demo-Principal`` header.
  Constructing it raises if HEALING_EXECUTION_MODE=LIVE or DEMO_MODE=false (invariant I14).
- ``TokenAuthProvider``: opaque bearer tokens stored only as SHA-256 hashes in a
  ``PrincipalStore``. ``create_principal`` mints a token (shown once). An OIDC provider can be
  added later as another ``AuthProvider`` without touching approval code.
- ``PasswordLogin``: optional sign-in for HUMAN token principals. Passwords are stored only as
  salted scrypt hashes; a successful sign-in returns a short-lived session token (stored only as a
  SHA-256 hash) that ``TokenAuthProvider`` accepts as a bearer token. Repeated failures lock the
  account for a while. SERVICE principals never get passwords.

A provider failure raises ``AuthProviderUnavailableError`` so callers fail closed (Rule 7).
"""

import base64
import hashlib
import hmac
import secrets
import threading
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping
from datetime import datetime, timedelta
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field

from core.config import ExecutionMode, Settings
from core.logging_setup import get_logger
from core.models.auth import Principal
from core.models.base import utcnow
from core.models.enums import PrincipalType, Role

__all__ = [
    "AuthProvider",
    "AuthProviderUnavailableError",
    "CredentialStore",
    "InMemoryCredentialStore",
    "LoginError",
    "LoginResult",
    "PasswordLogin",
    "PasswordPolicyError",
    "StoredCredential",
    "StoredSession",
    "hash_password",
    "verify_password",
    "DemoAuthNotAllowedError",
    "DemoAuthProvider",
    "InMemoryPrincipalStore",
    "Principal",
    "PrincipalStore",
    "RequestLike",
    "StoredPrincipal",
    "TokenAuthProvider",
    "create_principal",
    "hash_token",
]

_log = get_logger(__name__)

DEMO_HEADER = "x-demo-principal"


class RequestLike(Protocol):
    """Anything with case-insensitive-or-lowercase ``headers`` (FastAPI/Starlette requests qualify)."""

    @property
    def headers(self) -> Mapping[str, str]: ...


class AuthProviderUnavailableError(RuntimeError):
    """The auth backend could not be consulted. Callers must treat this as BLOCKED."""


class DemoAuthNotAllowedError(RuntimeError):
    """DemoAuthProvider cannot run under LIVE execution or with DEMO_MODE=false."""


def _header(request: RequestLike, name: str) -> str | None:
    headers = request.headers
    value = headers.get(name)
    if value is None:
        for key, val in headers.items():
            if key.lower() == name.lower():
                return val
    return value


class AuthProvider(ABC):
    name: str

    @abstractmethod
    def authenticate(self, request: RequestLike) -> Principal | None:
        """Return the authenticated principal, None if unauthenticated.

        Raises AuthProviderUnavailableError if the backend cannot be consulted.
        """

    @abstractmethod
    def lookup(self, principal_id: str) -> Principal | None:
        """Current definition of a principal (re-checked before execution: does the approver
        still hold the role?). None if unknown or disabled.

        Raises AuthProviderUnavailableError if the backend cannot be consulted.
        """

    def grants(self, principal_id: str) -> "PrincipalGrants":
        """Who created the principal and gave its roles (SPEC L5). Fixed principals: the operator's."""
        return PrincipalGrants()

    def approver_candidates(self) -> list[str]:
        """The ids that may be listed in a pipeline's approver_ids now (SPEC L5): enabled HUMAN principals holding
        APPROVER, sorted. For Register Pipeline's picker; the registration and approval checks stay the authority.
        Raises AuthProviderUnavailableError if the backend cannot be consulted."""
        return []


def _approvers(principals: Iterable[Principal | None]) -> list[str]:
    return sorted(p.principal_id for p in principals
                  if p is not None and p.principal_type is PrincipalType.HUMAN and p.has_role(Role.APPROVER))


# ----------------------------------------------------------------------------- demo

DEMO_PRINCIPALS: Mapping[str, Principal] = {
    p.principal_id: p
    for p in (
        Principal(principal_id="demo-engineer", principal_type=PrincipalType.HUMAN,
                  roles=frozenset({Role.ENGINEER, Role.APPROVER}), auth_method="demo"),
        Principal(principal_id="demo-approver-2", principal_type=PrincipalType.HUMAN,
                  roles=frozenset({Role.APPROVER}), auth_method="demo"),
        Principal(principal_id="demo-viewer", principal_type=PrincipalType.HUMAN,
                  roles=frozenset({Role.VIEWER}), auth_method="demo"),
        Principal(principal_id="demo-admin", principal_type=PrincipalType.HUMAN,
                  roles=frozenset({Role.ADMIN}), auth_method="demo"),
        Principal(principal_id="demo-agent", principal_type=PrincipalType.SERVICE,
                  roles=frozenset({Role.ENGINEER}), auth_method="demo"),
    )
}


class DemoAuthProvider(AuthProvider):
    name = "demo"

    def __init__(self, settings: Settings) -> None:
        if settings.healing_execution_mode is ExecutionMode.LIVE:
            raise DemoAuthNotAllowedError("DemoAuthProvider is refused when HEALING_EXECUTION_MODE=LIVE")
        if not settings.demo_mode:
            raise DemoAuthNotAllowedError("DemoAuthProvider requires DEMO_MODE=true")
        self._principals = dict(DEMO_PRINCIPALS)

    def authenticate(self, request: RequestLike) -> Principal | None:
        selected = _header(request, DEMO_HEADER)
        if not selected:
            return None
        return self._principals.get(selected.strip())

    def lookup(self, principal_id: str) -> Principal | None:
        return self._principals.get(principal_id)

    def approver_candidates(self) -> list[str]:
        return _approvers(self._principals.values())


# ----------------------------------------------------------------------------- token


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def unusable_token_hash() -> str:
    """The hash of a random token nobody was given: what a disabled principal's token hash becomes (SPEC Part O),
    so its old token never matches again, even after it is re-enabled."""
    return hash_token(secrets.token_urlsafe(32))


OPERATOR_CLI = "operator (CLI)"  # SPEC L5, A8: who created a principal or gave a role, when the CLI did it


class PrincipalGrants(BaseModel):
    """SPEC L5 (distinct people for HIGH risk): who created a principal and who last gave it each role. A principal
    without a record predates it and was created with the CLI, so it counts as OPERATOR_CLI."""

    model_config = ConfigDict(frozen=True)

    created_by: str = OPERATOR_CLI
    role_granted_by: dict[str, str] = Field(default_factory=dict)  # role value -> who gave it

    def granted(self, role: Role) -> str:
        return self.role_granted_by.get(role.value, OPERATOR_CLI)

    def after_roles_change(self, old: frozenset[Role], new: frozenset[Role], by: str) -> "PrincipalGrants":
        grants = {r: g for r, g in self.role_granted_by.items() if Role(r) in new}
        grants.update({r.value: by for r in new - old})
        return self.model_copy(update={"role_granted_by": grants})


class StoredPrincipal(BaseModel):
    model_config = ConfigDict(frozen=True)

    principal: Principal
    token_hash: str
    disabled: bool = False


class PrincipalStore(ABC):
    """Persistence for token principals. Phase 5 provides a database-backed store."""

    @abstractmethod
    def add(self, stored: StoredPrincipal) -> None: ...

    @abstractmethod
    def find_by_token_hash(self, token_hash: str) -> StoredPrincipal | None: ...

    def find_by_id(self, principal_id: str) -> StoredPrincipal | None:
        """Look a principal up by id. Stores that cannot must fail closed (raise)."""
        raise LookupError(f"{type(self).__name__} does not support lookup by principal id")

    def grants(self, principal_id: str) -> PrincipalGrants:
        """Who created the principal and gave its roles (OPERATOR_CLI when nothing else is recorded)."""
        return PrincipalGrants()

    def record_grants(self, principal_id: str, grants: PrincipalGrants) -> None:
        raise LookupError(f"{type(self).__name__} does not record grants")

    def ids(self) -> list[str]:
        """Every principal id, enabled or not. Stores that cannot list must fail closed (raise)."""
        raise LookupError(f"{type(self).__name__} does not list principals")


class InMemoryPrincipalStore(PrincipalStore):
    def __init__(self) -> None:
        self._by_hash: dict[str, StoredPrincipal] = {}
        self._grants: dict[str, PrincipalGrants] = {}

    def grants(self, principal_id: str) -> PrincipalGrants:
        return self._grants.get(principal_id, PrincipalGrants())

    def record_grants(self, principal_id: str, grants: PrincipalGrants) -> None:
        self._grants[principal_id] = grants

    def add(self, stored: StoredPrincipal) -> None:
        if any(s.principal.principal_id == stored.principal.principal_id for s in self._by_hash.values()):
            raise ValueError(f"principal {stored.principal.principal_id!r} already exists")
        self._by_hash[stored.token_hash] = stored

    def find_by_token_hash(self, token_hash: str) -> StoredPrincipal | None:
        for known_hash, stored in self._by_hash.items():
            if hmac.compare_digest(known_hash, token_hash):
                return stored
        return None

    def find_by_id(self, principal_id: str) -> StoredPrincipal | None:
        return next((s for s in self._by_hash.values() if s.principal.principal_id == principal_id), None)

    def ids(self) -> list[str]:
        return [s.principal.principal_id for s in self._by_hash.values()]

    def update(self, principal_id: str, *, roles: frozenset[Role] | None = None, disabled: bool | None = None,
               by: str = OPERATOR_CLI) -> None:
        """Change a principal's roles or disable it. A role newly given is recorded as given by ``by``."""
        for token_hash, stored in self._by_hash.items():
            if stored.principal.principal_id == principal_id:
                principal = stored.principal if roles is None else stored.principal.model_copy(update={"roles": roles})
                if roles is not None:
                    self._grants[principal_id] = self.grants(principal_id).after_roles_change(
                        stored.principal.roles, roles, by)
                if disabled:  # SPEC Part O: the token dies with the disable; re-enabling never revives it
                    del self._by_hash[token_hash]
                    token_hash = unusable_token_hash()
                self._by_hash[token_hash] = StoredPrincipal(
                    principal=principal, token_hash=token_hash,
                    disabled=stored.disabled if disabled is None else disabled)
                return
        raise KeyError(principal_id)


def create_principal(
    store: PrincipalStore,
    principal_id: str,
    principal_type: PrincipalType,
    roles: frozenset[Role],
    *,
    created_by: str = OPERATOR_CLI,
    granted_by: str | None = None,
) -> tuple[Principal, str]:
    """Create a principal and return it with its raw bearer token. Only the hash is stored. Who created it, and who
    gave its roles (``granted_by``, default the creator), are recorded (SPEC L5)."""
    token = secrets.token_urlsafe(32)
    principal = Principal(
        principal_id=principal_id, principal_type=principal_type, roles=roles, auth_method="token"
    )
    store.add(StoredPrincipal(principal=principal, token_hash=hash_token(token)))
    giver = granted_by or created_by
    store.record_grants(principal_id, PrincipalGrants(created_by=created_by,
                                                      role_granted_by={r.value: giver for r in roles}))
    return principal, token


# ----------------------------------------------------------------------------- password sign-in


MIN_PASSWORD_LENGTH = 12
_SCRYPT_N, _SCRYPT_R, _SCRYPT_P = 2**14, 8, 1


def hash_password(password: str, *, salt: bytes | None = None) -> str:
    """Salted scrypt hash, self-describing: ``scrypt$n$r$p$salt$hash`` (base64)."""
    salt = salt or secrets.token_bytes(16)
    digest = hashlib.scrypt(password.encode("utf-8"), salt=salt, n=_SCRYPT_N, r=_SCRYPT_R, p=_SCRYPT_P, dklen=32)
    b64 = base64.b64encode
    return f"scrypt${_SCRYPT_N}${_SCRYPT_R}${_SCRYPT_P}${b64(salt).decode()}${b64(digest).decode()}"


def verify_password(password: str, encoded: str) -> bool:
    try:
        scheme, n, r, p, salt, digest = encoded.split("$")
        if scheme != "scrypt":
            return False
        expected = base64.b64decode(digest)
        actual = hashlib.scrypt(password.encode("utf-8"), salt=base64.b64decode(salt), n=int(n), r=int(r),
                                p=int(p), dklen=len(expected))
    except (ValueError, TypeError):
        return False
    return hmac.compare_digest(actual, expected)


# Verified for unknown principals, so a missing account costs the same time as a wrong password.
_DUMMY_HASH = hash_password("dummy-password-for-timing", salt=bytes(16))


class StoredCredential(BaseModel):
    model_config = ConfigDict(frozen=True)

    principal_id: str
    password_hash: str
    failed_attempts: int = 0
    locked_until: datetime | None = None
    must_change: bool = False  # SPEC Part O: a one-time password; only "change my password" until it is changed


class StoredSession(BaseModel):
    model_config = ConfigDict(frozen=True)

    session_hash: str
    principal_id: str
    created_at: datetime
    expires_at: datetime
    revoked: bool = False


class CredentialStore(ABC):
    """Persistence for password hashes and sign-in sessions (hashes only, never raw secrets)."""

    @abstractmethod
    def get_credential(self, principal_id: str) -> StoredCredential | None: ...

    @abstractmethod
    def save_credential(self, credential: StoredCredential) -> None: ...

    @abstractmethod
    def add_session(self, session: StoredSession) -> None: ...

    @abstractmethod
    def find_session(self, session_hash: str) -> StoredSession | None: ...

    @abstractmethod
    def revoke_session(self, session_hash: str) -> None: ...

    @abstractmethod
    def revoke_sessions_for(self, principal_id: str) -> None: ...


class InMemoryCredentialStore(CredentialStore):
    def __init__(self) -> None:
        self.credentials: dict[str, StoredCredential] = {}
        self.sessions: dict[str, StoredSession] = {}

    def get_credential(self, principal_id: str) -> StoredCredential | None:
        return self.credentials.get(principal_id)

    def save_credential(self, credential: StoredCredential) -> None:
        self.credentials[credential.principal_id] = credential

    def add_session(self, session: StoredSession) -> None:
        self.sessions[session.session_hash] = session

    def find_session(self, session_hash: str) -> StoredSession | None:
        return next((s for h, s in self.sessions.items() if hmac.compare_digest(h, session_hash)), None)

    def revoke_session(self, session_hash: str) -> None:
        if session_hash in self.sessions:
            self.sessions[session_hash] = self.sessions[session_hash].model_copy(update={"revoked": True})

    def revoke_sessions_for(self, principal_id: str) -> None:
        for key, session in list(self.sessions.items()):
            if session.principal_id == principal_id:
                self.sessions[key] = session.model_copy(update={"revoked": True})


class PasswordPolicyError(ValueError):
    """The password cannot be set (policy, unknown principal, or a SERVICE principal)."""


class LoginError(Exception):
    """Sign-in refused. ``locked`` is True while the account is temporarily locked."""

    def __init__(self, message: str, *, locked: bool = False, principal_known: bool = False) -> None:
        super().__init__(message)
        self.locked = locked
        self.principal_known = principal_known


class LoginResult(BaseModel):
    model_config = ConfigDict(frozen=True)

    token: str
    expires_at: datetime
    principal: Principal


class PasswordLogin:
    """Password sign-in that yields short-lived session bearer tokens for HUMAN principals."""

    def __init__(
        self,
        principals: PrincipalStore,
        credentials: CredentialStore,
        *,
        session_ttl_minutes: int = 480,
        max_failures: int = 5,
        lockout_minutes: int = 15,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self._principals = principals
        self._credentials = credentials
        self._ttl = timedelta(minutes=session_ttl_minutes)
        self._max_failures = max_failures
        self._lockout = timedelta(minutes=lockout_minutes)
        self._clock = clock
        self._lock = threading.Lock()  # guards the failure counter / lockout read-modify-write only

    def set_password(self, principal_id: str, password: str, *, must_change: bool = False) -> None:
        """Set a password and end the principal's sessions. ``must_change`` marks a one-time password (SPEC
        Part O): until the principal changes it, only POST /auth/password is allowed."""
        stored = self._principals.find_by_id(principal_id)
        if stored is None:
            raise PasswordPolicyError(f"unknown principal {principal_id!r}")
        if stored.principal.principal_type is not PrincipalType.HUMAN:
            raise PasswordPolicyError("SERVICE principals authenticate with API tokens only, never passwords")
        if len(password) < MIN_PASSWORD_LENGTH:
            raise PasswordPolicyError(f"password must be at least {MIN_PASSWORD_LENGTH} characters")
        self._credentials.save_credential(StoredCredential(principal_id=principal_id,
                                                           password_hash=hash_password(password),
                                                           must_change=must_change))
        self._credentials.revoke_sessions_for(principal_id)  # a password change ends existing sessions

    @property
    def max_failures(self) -> int:
        """Wrong passwords in a row before the account is locked."""
        return self._max_failures

    @property
    def lockout_minutes(self) -> int:
        return int(self._lockout.total_seconds() // 60)

    def unlock(self, principal_id: str) -> tuple[int, datetime | None]:
        """Clear the lock and the failure count, keeping the password (SPEC Part M). Returns (failures cleared, when the
        lock was set or None). A lock is set after max_failures wrong passwords and resets the stored count, so a lock
        counts as those failures plus any stored since."""
        stored = self._principals.find_by_id(principal_id)
        if stored is None:
            raise PasswordPolicyError(f"unknown principal {principal_id!r}")
        if stored.principal.principal_type is not PrincipalType.HUMAN:
            raise PasswordPolicyError("SERVICE principals have no password, so nothing to unlock")
        with self._lock:
            credential = self._credentials.get_credential(principal_id)
            if credential is None:
                raise PasswordPolicyError(f"{principal_id} has no password, so nothing to unlock")
            locked_at = None if credential.locked_until is None else credential.locked_until - self._lockout
            cleared = credential.failed_attempts + (self._max_failures if locked_at is not None else 0)
            self._credentials.save_credential(credential.model_copy(update={"failed_attempts": 0,
                                                                           "locked_until": None}))
        return cleared, locked_at

    def must_change(self, principal_id: str) -> bool:
        """True while the principal still holds a one-time password (SPEC Part O)."""
        credential = self._credentials.get_credential(principal_id)
        return credential is not None and credential.must_change

    def end_sessions(self, principal_id: str) -> None:
        """End every sign-in session of the principal (SPEC Part O: disabling is immediate)."""
        self._credentials.revoke_sessions_for(principal_id)

    def login(self, principal_id: str, password: str) -> LoginResult:
        stored = self._verify(principal_id, password)
        now = self._clock()
        token = secrets.token_urlsafe(32)
        expires_at = now + self._ttl
        self._credentials.add_session(StoredSession(session_hash=hash_token(token), principal_id=principal_id,
                                                    created_at=now, expires_at=expires_at))
        return LoginResult(token=token, expires_at=expires_at,
                           principal=stored.principal.model_copy(update={"auth_method": "password"}))

    def change_password(self, principal_id: str, current_password: str, new_password: str) -> None:
        """Self-service change. The current password is checked under the same lockout rules as sign-in;
        on success every session of the principal (including the caller's) is revoked."""
        self._verify(principal_id, current_password)
        if hmac.compare_digest(current_password.encode("utf-8"), new_password.encode("utf-8")):
            raise PasswordPolicyError("the new password must differ from the current one")
        self.set_password(principal_id, new_password)

    def _verify(self, principal_id: str, password: str) -> StoredPrincipal:
        """Check a password, counting failures towards the lockout. Raises LoginError when refused.

        The slow scrypt check runs outside any lock, so sign-in attempts never stall other work (A-10). The
        failure counter is then re-read and updated under this object's own lock, so parallel wrong guesses are
        all counted and none can slip past a lockout that another attempt just set."""
        now = self._clock()
        stored = self._principals.find_by_id(principal_id)
        credential = self._credentials.get_credential(principal_id)
        if (stored is None or credential is None or stored.disabled
                or stored.principal.principal_type is not PrincipalType.HUMAN):
            verify_password(password, _DUMMY_HASH)
            raise LoginError("invalid credentials", principal_known=stored is not None)
        if credential.locked_until is not None and now < credential.locked_until:
            raise LoginError("account temporarily locked after repeated failed sign-ins", locked=True,
                             principal_known=True)
        ok = verify_password(password, credential.password_hash)
        with self._lock:
            current = self._credentials.get_credential(principal_id) or credential
            if current.locked_until is not None and self._clock() < current.locked_until:
                raise LoginError("account temporarily locked after repeated failed sign-ins", locked=True,
                                 principal_known=True)
            if current.password_hash != credential.password_hash:  # changed meanwhile: judge the new one
                ok = verify_password(password, current.password_hash)
            if not ok:
                failures = current.failed_attempts + 1
                locked = failures >= self._max_failures
                self._credentials.save_credential(current.model_copy(update={
                    "failed_attempts": 0 if locked else failures,
                    "locked_until": now + self._lockout if locked else None}))
                raise LoginError("invalid credentials", locked=locked, principal_known=True)
            self._credentials.save_credential(current.model_copy(update={"failed_attempts": 0, "locked_until": None}))
        return stored

    def logout(self, token: str) -> bool:
        session_hash = hash_token(token)
        if self._credentials.find_session(session_hash) is None:
            return False
        self._credentials.revoke_session(session_hash)
        return True

    def authenticate_session(self, token: str) -> Principal | None:
        session = self._credentials.find_session(hash_token(token))
        if session is None or session.revoked or self._clock() >= session.expires_at:
            return None
        stored = self._principals.find_by_id(session.principal_id)
        if stored is None or stored.disabled or stored.principal.principal_type is not PrincipalType.HUMAN:
            return None
        return stored.principal.model_copy(update={"auth_method": "password"})


class TokenAuthProvider(AuthProvider):
    name = "token"

    def __init__(self, store: PrincipalStore, sessions: PasswordLogin | None = None) -> None:
        self._store = store
        self._sessions = sessions

    @staticmethod
    def bearer(request: RequestLike) -> str | None:
        header = _header(request, "authorization")
        if not header:
            return None
        scheme, _, token = header.partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            return None
        return token.strip()

    def authenticate(self, request: RequestLike) -> Principal | None:
        token = self.bearer(request)
        if token is None:
            return None
        try:
            stored = self._store.find_by_token_hash(hash_token(token))
            if stored is None and self._sessions is not None:
                return self._sessions.authenticate_session(token)  # a password sign-in session
        except Exception as exc:  # backend failure must fail closed, never authenticate
            _log.error("auth_store_unavailable", extra={"error": type(exc).__name__})
            raise AuthProviderUnavailableError("principal store unavailable") from exc
        if stored is None or stored.disabled:
            return None
        return stored.principal

    def approver_candidates(self) -> list[str]:
        try:
            ids = self._store.ids()
        except Exception as exc:  # backend failure must fail closed
            _log.error("auth_store_unavailable", extra={"error": type(exc).__name__})
            raise AuthProviderUnavailableError("principal store unavailable") from exc
        return _approvers(self.lookup(principal_id) for principal_id in ids)

    def grants(self, principal_id: str) -> PrincipalGrants:
        try:
            return self._store.grants(principal_id)
        except Exception as exc:  # backend failure must fail closed
            _log.error("auth_store_unavailable", extra={"error": type(exc).__name__})
            raise AuthProviderUnavailableError("principal store unavailable") from exc

    def lookup(self, principal_id: str) -> Principal | None:
        try:
            stored = self._store.find_by_id(principal_id)
        except Exception as exc:  # backend failure must fail closed
            _log.error("auth_store_unavailable", extra={"error": type(exc).__name__})
            raise AuthProviderUnavailableError("principal store unavailable") from exc
        if stored is None or stored.disabled:
            return None
        return stored.principal
