"""Server-side request safety for user-supplied Airflow URLs (Phase 7, X1).

The API fetches URLs that a person typed in, so every destination is checked (SSRF defence):

- only http and https; no credentials, query or fragment inside the URL;
- link-local and cloud-metadata addresses are always refused (169.254.0.0/16, fe80::/10,
  169.254.169.254, fd00:ec2::254, 100.100.100.200 ...), as are unspecified, multicast and reserved ones;
- loopback, private and other non-global addresses are refused unless the host name is listed in
  AIRFLOW_ALLOWED_HOSTS; loopback additionally requires DEMO_MODE;
- every address the name resolves to must pass, and the HTTP layer re-resolves and re-checks on each
  request and connects to the checked address (DNS rebinding defence; see adapters/airflow/safe_http.py).

This module only decides. It performs DNS lookups through an injectable resolver and no HTTP.
"""

import ipaddress
import socket
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from urllib.parse import urlsplit

Resolver = Callable[[str, int], list[str]]

_METADATA = frozenset(ipaddress.ip_address(a) for a in (
    "169.254.169.254", "169.254.170.2", "fd00:ec2::254", "100.100.100.200", "192.0.0.192"))


class UnsafeUrlError(ValueError):
    """The destination is not allowed. The message names the rule, never a credential. ``rule`` is a fixed code for
    callers that show a plain reason instead of the message (which can name the host)."""

    def __init__(self, message: str, rule: str = "invalid") -> None:
        super().__init__(message)
        self.rule = rule


def system_resolver(host: str, port: int) -> list[str]:
    try:
        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise UnsafeUrlError(f"cannot resolve host {host!r}", "unresolvable") from exc
    return sorted({info[4][0] for info in infos})


@dataclass(frozen=True)
class UrlPolicy:
    allowed_hosts: frozenset[str] = field(default_factory=frozenset)
    demo_mode: bool = False

    @classmethod
    def from_env(cls, raw_allowlist: str | None, demo_mode: bool) -> "UrlPolicy":
        hosts = frozenset(h.strip().lower().rstrip(".") for h in (raw_allowlist or "").split(",") if h.strip())
        return cls(allowed_hosts=hosts, demo_mode=demo_mode)


@dataclass(frozen=True)
class SafeTarget:
    scheme: str
    host: str
    port: int
    base_path: str
    addresses: tuple[str, ...]

    @property
    def origin(self) -> str:
        return f"{self.scheme}://{self.host}:{self.port}"


def _normalize_host(host: str) -> str:
    return host.strip().lower().rstrip(".")


def check_address(address: str, host: str, policy: UrlPolicy) -> None:
    """Raise UnsafeUrlError unless this resolved address may be contacted for ``host``."""
    try:
        ip = ipaddress.ip_address(address.split("%", 1)[0])
    except ValueError as exc:
        raise UnsafeUrlError(f"{host!r} resolved to an invalid address", "unresolvable") from exc
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if ip in _METADATA or ip.is_link_local:
        raise UnsafeUrlError(f"{host!r} resolves to a link-local or cloud-metadata address; always refused",
                             "metadata")
    if ip.is_unspecified or ip.is_multicast or ip.is_reserved:
        raise UnsafeUrlError(f"{host!r} resolves to an unspecified, multicast or reserved address", "reserved")
    allowlisted = _normalize_host(host) in policy.allowed_hosts
    if ip.is_loopback:
        if not (allowlisted and policy.demo_mode):
            raise UnsafeUrlError(f"{host!r} resolves to loopback; allowed only in DEMO_MODE for a host listed "
                                 "in AIRFLOW_ALLOWED_HOSTS", "loopback")
        return
    if not ip.is_global and not allowlisted:
        raise UnsafeUrlError(f"{host!r} resolves to a private or internal address; add the host to "
                             "AIRFLOW_ALLOWED_HOSTS to allow it", "private")


def check_addresses(addresses: Iterable[str], host: str, policy: UrlPolicy) -> tuple[str, ...]:
    resolved = tuple(addresses)
    if not resolved:
        raise UnsafeUrlError(f"{host!r} did not resolve to any address", "unresolvable")
    for address in resolved:
        check_address(address, host, policy)
    return resolved


def check_web_url(url: str) -> str:
    """Validate the address people open Airflow at in a browser (Phase 2.4), and return it without a trailing "/".

    The server never fetches it, so nothing is resolved; it is only shown as links. It must still be a plain
    http(s) address: no other scheme (javascript:, data:), no credentials, query or fragment, no whitespace."""
    url = url.strip(" ") if isinstance(url, str) else url  # only spaces: a control character anywhere is refused
    if not isinstance(url, str) or not url or len(url) > 2048 or any(c in url for c in "\r\n\t\x00 "):
        raise UnsafeUrlError("web address is malformed")
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme not in ("http", "https"):
        raise UnsafeUrlError(f"web address scheme {scheme or '(none)'!r} is not allowed; use http or https")
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise UnsafeUrlError("credentials must not be part of the web address")
    if parts.query or parts.fragment or "?" in url or "#" in url:
        raise UnsafeUrlError("the web address must not contain a query or fragment")
    if not parts.hostname:
        raise UnsafeUrlError("web address has no host")
    try:
        parts.port
    except ValueError as exc:
        raise UnsafeUrlError("web address has an invalid port") from exc
    return url.rstrip("/")


def check_base_url(url: str, policy: UrlPolicy, resolver: Resolver = system_resolver) -> SafeTarget:
    """Validate a user-supplied Airflow base URL and every address it resolves to."""
    if not isinstance(url, str) or len(url) > 2048 or any(c in url for c in "\r\n\t\x00 "):
        raise UnsafeUrlError("URL is malformed")
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme not in ("http", "https"):
        raise UnsafeUrlError(f"scheme {scheme or '(none)'!r} is not allowed; use http or https")
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        raise UnsafeUrlError("credentials must not be part of the URL; enter them in the credential fields")
    if parts.query or parts.fragment:
        raise UnsafeUrlError("the base URL must not contain a query or fragment")
    host = _normalize_host(parts.hostname or "")
    if not host:
        raise UnsafeUrlError("URL has no host")
    try:
        port = parts.port or (443 if scheme == "https" else 80)
    except ValueError as exc:
        raise UnsafeUrlError("URL has an invalid port") from exc
    addresses = check_addresses(resolver(host, port), host, policy)
    return SafeTarget(scheme=scheme, host=host, port=port, base_path=parts.path.rstrip("/"), addresses=addresses)
