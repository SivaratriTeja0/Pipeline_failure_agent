"""Recording proxy for the LOCAL live test (Phase 8, Y4). Not part of the application.

    python recorder.py --upstream http://airflow:8080 --port 8099

The agent's API container is pointed at this proxy (the only host on its AIRFLOW_ALLOWED_HOSTS); every request is
forwarded unchanged to the throwaway Airflow and recorded: method, path, query, request JSON, response status and
body, and which Airflow user made it (the username from Basic auth, or the ``sub`` claim of a JWT). The
Authorization header itself and any password are never recorded.

    GET  /_recorder/log     -> the recorded requests (JSON)
    POST /_recorder/reset   -> forget them
"""

import argparse
import base64
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx

MAX_BODY = 200_000
_lock = threading.Lock()
_log: list[dict[str, Any]] = []


def _who(authorization: str | None) -> str | None:
    if not authorization:
        return None
    scheme, _, value = authorization.partition(" ")
    try:
        if scheme.lower() == "basic":
            return base64.b64decode(value).decode("utf-8").split(":", 1)[0]
        if scheme.lower() == "bearer" and value.count(".") == 2:
            payload = value.split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
            return str(claims.get("sub") or claims.get("username") or "bearer")
    except (ValueError, UnicodeDecodeError):
        return "unparseable"
    return scheme.lower()


def _body(raw: bytes, content_type: str | None) -> Any:
    if not raw:
        return None
    text = raw[:MAX_BODY].decode("utf-8", errors="replace")
    if content_type and "json" in content_type:
        try:
            return json.loads(text)
        except ValueError:
            return text
    return text


def make_handler(upstream: str) -> type[BaseHTTPRequestHandler]:
    client = httpx.Client(base_url=upstream, timeout=60.0)

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args: Any) -> None:  # quiet
            return

        def _reply(self, status: int, payload: bytes, content_type: str = "application/json") -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def _forward(self) -> None:
            if self.path.startswith("/_recorder/"):
                if self.command == "GET" and self.path == "/_recorder/log":
                    with _lock:
                        return self._reply(200, json.dumps(_log).encode("utf-8"))
                if self.command == "POST" and self.path == "/_recorder/reset":
                    with _lock:
                        _log.clear()
                    return self._reply(200, b"{}")
                return self._reply(404, b"{}")
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            headers = {k: v for k, v in self.headers.items() if k.lower() not in ("host", "content-length", "connection")}
            path, _, query = self.path.partition("?")
            entry: dict[str, Any] = {"method": self.command, "path": path, "query": query,
                                     "user": _who(self.headers.get("Authorization")),
                                     "request": _body(raw, self.headers.get("Content-Type"))}
            try:
                response = client.request(self.command, self.path, content=raw or None, headers=headers)
            except httpx.HTTPError as exc:
                entry.update(status=None, error=type(exc).__name__)
                with _lock:
                    _log.append(entry)
                return self._reply(502, b'{"detail": "recorder: upstream unreachable"}')
            entry.update(status=response.status_code, content_type=response.headers.get("content-type"),
                         response=_body(response.content, response.headers.get("content-type")))
            with _lock:
                entry["seq"] = len(_log) + 1
                _log.append(entry)
            self._reply(response.status_code, response.content,
                        response.headers.get("content-type") or "application/octet-stream")

        do_GET = do_POST = do_PATCH = do_PUT = do_DELETE = _forward

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--port", type=int, default=8099)
    args = parser.parse_args()
    ThreadingHTTPServer(("0.0.0.0", args.port), make_handler(args.upstream)).serve_forever()


if __name__ == "__main__":
    main()
