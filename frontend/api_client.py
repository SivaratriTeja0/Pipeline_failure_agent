"""Thin HTTP client used by the Streamlit UI. The UI holds no authority of its own: every action is a
call to the authenticated API, which enforces roles, approver membership and the healing rules."""

from typing import Any

import httpx


# The API build this UI was written against (api/routes.py API_VERSION). An older API process lacks routes
# the UI calls, which used to surface only as "API refused (404): Not Found" (audit finding A-01).
EXPECTED_API_VERSION = "0.7.0"


class ApiError(RuntimeError):
    def __init__(self, status: int, detail: str, path: str = "", reason: str | None = None) -> None:
        super().__init__(f"{status}: {detail}")
        self.status = status
        self.detail = detail
        self.path = path
        self.reason = reason  # a fixed code the API adds for a refusal a page may act on (e.g. version_unknown)

    @property
    def route_missing(self) -> bool:
        """FastAPI's unmatched-route reply. A missing *resource* always carries a specific detail instead."""
        return self.status == 404 and self.detail == "Not Found"

    def describe(self, api_url: str) -> str:
        if self.route_missing:
            return (f"The API at {api_url} has no route {self.path or '(unknown)'}: it is probably an older build "
                    "that is still running. Restart the API from this version of the code "
                    "(python -m uvicorn api.main:app --port 8000 --no-proxy-headers), then reload this page.")
        if self.status >= 500:  # a problem on the agent's own server: the person using it cannot fix it
            return (f"The agent's server could not do this ({self.status}): {self.detail}. If it keeps happening, "
                    "ask the person who runs this agent.")
        return f"API refused ({self.status}): {self.detail}"


def version_warning(health: dict[str, Any], api_url: str) -> str | None:
    """A warning when /health shows a different (or no) API build than this UI expects; None when they match."""
    reported = health.get("api_version")
    if reported == EXPECTED_API_VERSION:
        return None
    seen = f"reports version {reported}" if reported else "does not report a version (an older build)"
    return (f"The API at {api_url} {seen}; this UI expects {EXPECTED_API_VERSION}. Some pages may fail with "
            "'Not Found'. Restart the API from this version of the code.")


class TriageApi:
    def __init__(self, base_url: str, *, token: str | None = None, demo_principal: str | None = None,
                 http: httpx.Client | None = None) -> None:
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        elif demo_principal:
            headers["X-Demo-Principal"] = demo_principal
        self._http = http or httpx.Client(base_url=base_url, timeout=60)
        self._headers = headers

    def _check(self, response: httpx.Response) -> Any:
        if response.status_code >= 400:
            reason = None
            try:
                payload = response.json()
                detail = payload.get("detail", response.text)
                reason = payload.get("reason") if isinstance(payload.get("reason"), str) else None
            except (ValueError, AttributeError):
                detail = response.text
            raise ApiError(response.status_code, str(detail), response.request.url.path, reason)
        return response.json()

    def get(self, path: str, **params: Any) -> Any:
        return self._check(self._http.get(path, headers=self._headers, params=params or None))

    def post(self, path: str, body: Any) -> Any:
        return self._check(self._http.post(path, headers=self._headers, json=body))

    def put(self, path: str, body: Any) -> Any:
        return self._check(self._http.put(path, headers=self._headers, json=body))

    def delete(self, path: str) -> Any:
        return self._check(self._http.delete(path, headers=self._headers))

    def health(self) -> dict[str, Any]:
        return self._check(self._http.get("/health"))

    def login(self, principal_id: str, password: str, *, forwarded_for: str | None = None) -> dict[str, Any]:
        """Password sign-in; returns {token, expires_at, principal}. Sent without any existing credential.
        ``forwarded_for`` is the one browser address frontend/forwarding.py chose, or None (SPEC Part M): it is the
        only X-Forwarded-For the UI ever sends."""
        headers = {"Accept": "application/json"}
        if forwarded_for is not None:
            headers["X-Forwarded-For"] = forwarded_for
        return self._check(self._http.post("/auth/login", headers=headers,
                                           json={"principal_id": principal_id, "password": password}))
