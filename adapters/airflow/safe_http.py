"""HTTP clients for user-supplied Airflow URLs (Phase 7, X1): SSRF-safe by construction.

``GuardedTransport`` wraps httpx's transport and, on every request:

1. refuses any host other than the connection's own host (no cross-host requests);
2. re-resolves the host and re-checks every address with ``security.url_safety`` (DNS rebinding);
3. connects to the checked address itself (the URL host is replaced by the IP; the Host header and TLS
   SNI keep the original name, so certificates are still verified against it);
4. caps the response body (MAX bytes) while streaming it.

Redirects are never followed (``follow_redirects=False``); the read and action clients treat any 3xx as an
error. Timeouts are always set. Nothing here logs credentials.
"""

from collections.abc import Callable

import httpx

from adapters.base.interfaces import AdapterError
from security.url_safety import Resolver, SafeTarget, UnsafeUrlError, UrlPolicy, check_addresses, system_resolver

DEFAULT_MAX_RESPONSE_BYTES = 5_000_000
DEFAULT_TIMEOUT = httpx.Timeout(15.0, connect=5.0)


class BlockedDestinationError(AdapterError):
    """A request was refused by the URL safety rules before anything was sent."""


class ResponseTooLargeError(AdapterError):
    """The response exceeded the size limit and was discarded."""


class GuardedTransport(httpx.BaseTransport):
    def __init__(self, target: SafeTarget, policy: UrlPolicy, *, resolver: Resolver = system_resolver,
                 max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
                 inner: httpx.BaseTransport | None = None) -> None:
        self._target = target
        self._policy = policy
        self._resolver = resolver
        self._max = max_response_bytes
        self._inner = inner or httpx.HTTPTransport(retries=0)

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        host = (request.url.host or "").lower().rstrip(".")
        port = request.url.port or (443 if request.url.scheme == "https" else 80)
        if request.url.scheme != self._target.scheme or host != self._target.host or port != self._target.port:
            raise BlockedDestinationError("request to a different host than the connection's own was refused")
        try:
            addresses = check_addresses(self._resolver(host, port), host, self._policy)
        except UnsafeUrlError as exc:
            raise BlockedDestinationError(str(exc)) from exc
        pinned = request.url.copy_with(host=addresses[0])
        request.url = pinned
        request.headers["Host"] = host if port in (80, 443) else f"{host}:{port}"
        if request.url.scheme == "https":
            request.extensions = {**request.extensions, "sni_hostname": host}
        response = self._inner.handle_request(request)
        declared = response.headers.get("content-length")
        if declared and declared.isdigit() and int(declared) > self._max:
            response.close()
            raise ResponseTooLargeError(f"response larger than {self._max} bytes was refused")
        body = bytearray()
        try:
            for chunk in response.stream:
                body.extend(chunk)
                if len(body) > self._max:
                    raise ResponseTooLargeError(f"response larger than {self._max} bytes was refused")
        finally:
            response.close()
        # the body is buffered now; content-encoding stays so httpx still decodes it
        headers = [(k, v) for k, v in response.headers.multi_items() if k.lower() != "transfer-encoding"]
        return httpx.Response(response.status_code, headers=headers, content=bytes(body), request=request,
                              extensions={k: v for k, v in response.extensions.items() if k != "network_stream"})

    def close(self) -> None:
        self._inner.close()


def build_guarded_client(target: SafeTarget, policy: UrlPolicy, *, auth: httpx.Auth | None = None,
                         headers: dict[str, str] | None = None, resolver: Resolver = system_resolver,
                         max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
                         inner: httpx.BaseTransport | None = None,
                         timeout: httpx.Timeout = DEFAULT_TIMEOUT) -> httpx.Client:
    base = f"{target.scheme}://{target.host}:{target.port}{target.base_path}"
    transport = GuardedTransport(target, policy, resolver=resolver, max_response_bytes=max_response_bytes,
                                 inner=inner)
    return httpx.Client(base_url=base, auth=auth, headers={"Accept": "application/json", **(headers or {})},
                        timeout=timeout, follow_redirects=False, transport=transport)


def client_auth(username: str | None, password: str | None, token: str | None) -> tuple[httpx.Auth | None,
                                                                                         dict[str, str]]:
    """Basic auth or a bearer header for the connection's credentials."""
    if token:
        return None, {"Authorization": f"Bearer {token}"}
    if username and password:
        return httpx.BasicAuth(username, password), {}
    return None, {}


ClientFactory = Callable[[SafeTarget, UrlPolicy], httpx.Client]
