"""SecretStore: how connection credentials are kept (Phase 7, X1).

A credential field is stored in exactly one of two forms, never as plaintext:

- an environment-variable reference, written ``env:VARIABLE_NAME`` by the person connecting. Only the
  variable name is stored; the value is read from the server environment when a client is built. The name must
  be allowed for the credential's purpose (read or write) by ``security.credential_refs`` (SPEC B4), checked
  when it is sealed and again when it is unsealed.
- Fernet ciphertext (AES-128-CBC + HMAC-SHA256, from the ``cryptography`` package), encrypted with the key
  in SECRETS_ENCRYPTION_KEY. Without that key, literal credentials are refused.

The sealed form is an opaque JSON string. Nothing in this module logs, prints or returns a credential
except ``unseal``, which is called only when an HTTP client is constructed.
"""

import base64
import hashlib
import hmac
import json
from collections.abc import Mapping

from cryptography.fernet import Fernet, InvalidToken

from security.credential_refs import CredentialPurpose, CredentialReferenceError, ReferencePolicy

ENV_PREFIX = "env:"
FIELDS = ("username", "password", "token")


class SecretStoreError(ValueError):
    """A credential cannot be stored or recovered (message never contains the credential). ``operator`` is true when
    only the server's operator can fix it (a missing key or variable, a reference the lists do not allow)."""

    def __init__(self, message: str, operator: bool = False) -> None:
        super().__init__(message)
        self.operator = operator


# Keys that have ever been shown as examples (in docs, tutorials or this project) are public, so data sealed with
# them is not secret. Startup refuses them (Phase 8, Y2). The docs carry no sample key; a test fails if one ever
# appears in a tracked document without also being listed here.
DOCUMENTED_EXAMPLE_KEYS = frozenset({
    "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",  # the all-zero Fernet key, a common copy-paste placeholder
})


_FINGERPRINT_CONTEXT = b"pipeline-failure-triage/credential-fingerprint/v1"


def key_problem(raw: str | None) -> str:
    """Why SECRETS_ENCRYPTION_KEY cannot be used, or "" when it is a valid key of one's own (never echoes it)."""
    if not raw or not raw.strip():
        return "SECRETS_ENCRYPTION_KEY is not set"
    if raw.strip() in DOCUMENTED_EXAMPLE_KEYS:
        return "SECRETS_ENCRYPTION_KEY is a published example value"
    try:
        Fernet(raw.strip().encode("ascii"))
    except (ValueError, TypeError, UnicodeEncodeError):
        return "SECRETS_ENCRYPTION_KEY is not a valid Fernet key"
    return ""


class SecretStore:
    def __init__(self, encryption_key: str | None, env: Mapping[str, str],
                 policy: ReferencePolicy | None = None) -> None:
        self._env = env
        self._policy = policy or ReferencePolicy()  # no lists: every env: reference is refused (SPEC B4)
        self._fernet: Fernet | None = None
        self._fingerprint_key: bytes | None = None
        if encryption_key:
            if encryption_key.strip() in DOCUMENTED_EXAMPLE_KEYS:
                raise SecretStoreError("SECRETS_ENCRYPTION_KEY is a published example value and protects nothing; "
                                       "generate your own with: python -m api.cli generate-secrets-key")
            try:
                self._fernet = Fernet(encryption_key.encode("ascii"))
            except (ValueError, TypeError) as exc:
                raise SecretStoreError("SECRETS_ENCRYPTION_KEY is not a valid Fernet key "
                                       "(generate one with: python -m api.cli generate-secrets-key)") from exc
            # SPEC B4: a key of its own for fingerprints, derived from (never equal to) the encryption key
            raw = base64.urlsafe_b64decode(encryption_key.encode("ascii"))
            self._fingerprint_key = hmac.new(raw, _FINGERPRINT_CONTEXT, hashlib.sha256).digest()

    @property
    def can_encrypt(self) -> bool:
        return self._fernet is not None

    @staticmethod
    def generate_key() -> str:
        """A fresh random key; never one of the published example values."""
        while True:
            key = Fernet.generate_key().decode("ascii")
            if key not in DOCUMENTED_EXAMPLE_KEYS:
                return key

    def _check_reference(self, field: str, name: str, purpose: CredentialPurpose) -> None:
        try:
            self._policy.check(name, purpose)
        except CredentialReferenceError as exc:
            raise SecretStoreError(f"{field}: {exc}", operator=exc.operator) from exc

    def seal(self, values: Mapping[str, str | None], purpose: CredentialPurpose) -> str:
        """Seal username/password/token for one purpose (read or write). Each non-empty value is an ``env:``
        reference allowed for that purpose, or a literal that is encrypted. Returns the opaque string to persist."""
        sealed: dict[str, dict[str, str]] = {}
        for field in FIELDS:
            value = values.get(field)
            if not value:
                continue
            if value.startswith(ENV_PREFIX):
                name = value[len(ENV_PREFIX):]
                self._check_reference(field, name, purpose)
                sealed[field] = {"env": name}
            elif value.strip().lower().startswith(ENV_PREFIX):
                # ENV:NAME, Env:NAME, " env:NAME": meant as a reference, so never stored as a typed password
                raise SecretStoreError(f"{field}: environment reference must look like env:VARIABLE_NAME "
                                       "(lower-case env:, no surrounding spaces)")
            elif self._fernet is None:
                raise SecretStoreError(f"{field}: this server cannot store typed credentials (it has no "
                                       "SECRETS_ENCRYPTION_KEY); use an env:VARIABLE_NAME reference instead",
                                       operator=True)
            else:
                sealed[field] = {"enc": self._fernet.encrypt(value.encode("utf-8")).decode("ascii")}
        unknown = set(values) - set(FIELDS)
        if unknown:
            raise SecretStoreError(f"unknown credential fields {sorted(unknown)}")
        return json.dumps(sealed, sort_keys=True)

    def unseal(self, sealed: str, purpose: CredentialPurpose) -> dict[str, str | None]:
        """Recover the credentials for building an HTTP client for one purpose. A reference that is no longer
        allowed for that purpose, or whose variable is not set, raises (SPEC B4: checked again at use)."""
        try:
            data = json.loads(sealed or "{}")
        except ValueError as exc:
            raise SecretStoreError("stored credentials are unreadable") from exc
        out: dict[str, str | None] = dict.fromkeys(FIELDS)
        for field, entry in data.items():
            if field not in FIELDS or not isinstance(entry, dict):
                raise SecretStoreError("stored credentials are malformed")
            if "env" in entry:
                self._check_reference(field, entry["env"], purpose)
                value = self._env.get(entry["env"])
                if not value:
                    raise SecretStoreError(f"{field}: environment variable {entry['env']} is not set on the server",
                                           operator=True)
                out[field] = value
            elif "enc" in entry:
                if self._fernet is None:
                    raise SecretStoreError("SECRETS_ENCRYPTION_KEY is not configured; encrypted credentials "
                                           "cannot be used", operator=True)
                try:
                    out[field] = self._fernet.decrypt(entry["enc"].encode("ascii")).decode("utf-8")
                except InvalidToken as exc:
                    raise SecretStoreError(f"{field}: cannot decrypt (wrong SECRETS_ENCRYPTION_KEY?)",
                                           operator=True) from exc
            else:
                raise SecretStoreError("stored credentials are malformed")
        return out

    def fingerprint(self, values: Mapping[str, str | None]) -> str:
        """SPEC B4: HMAC-SHA256, under a key derived from SECRETS_ENCRYPTION_KEY, of the resolved username, password
        and token. Compared to detect a changed credential value (an env: reference repointed on the server). It is
        never shown, logged or returned, and it cannot be used to recover a credential."""
        if self._fingerprint_key is None:
            raise SecretStoreError("SECRETS_ENCRYPTION_KEY is not configured; credentials cannot be fingerprinted",
                                   operator=True)
        canonical = json.dumps([values.get(field) or None for field in FIELDS], separators=(",", ":"))
        return hmac.new(self._fingerprint_key, canonical.encode("utf-8"), hashlib.sha256).hexdigest()

    @staticmethod
    def describe(sealed: str) -> str:
        """'env_reference' when every stored field is an env reference, else 'encrypted' / 'none'."""
        data = json.loads(sealed or "{}")
        if not data:
            return "none"
        return "env_reference" if all("env" in entry for entry in data.values()) else "encrypted"

    @staticmethod
    def auth_kind(values: Mapping[str, str | None]) -> str:
        return "token" if values.get("token") else "basic"
