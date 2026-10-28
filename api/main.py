"""ASGI entry point:  uvicorn api.main:app --port 8000 --no-proxy-headers

--no-proxy-headers: only the agent's TRUSTED_PROXIES rule may read X-Forwarded-For (SPEC Part M); uvicorn's own
handling is on by default and trusts 127.0.0.1 (docs/ui_signin_proxy_check.md).

Configuration comes from the environment (and a local .env file if present). Startup fails fast on
unsafe combinations (core.config.validate_startup): e.g. AUTH_PROVIDER=demo with LIVE execution or
with DEMO_MODE=false; LIVE without HEALING_ENABLED, DEMO_MODE=false and a valid SECRETS_ENCRYPTION_KEY, or LIVE with
any AIRFLOW_WRITE_* set. Outside DEMO_MODE, /docs, /redoc and /openapi.json are not served.
"""

from pathlib import Path

from dotenv import find_dotenv, load_dotenv
from fastapi import FastAPI

from api.container import AppContainer
from api.routes import create_app
from core.config import Settings
from core.env_hygiene import env_file_warnings
from core.logging_setup import get_logger

_log = get_logger(__name__)


def build_app() -> FastAPI:
    found = find_dotenv()  # same search as load_dotenv() with no path: upward from this file
    load_dotenv(found or None)
    if found:  # names and problems only, never values (Phase 8, Y2)
        for warning in env_file_warnings(Path(found)):
            _log.warning("env_file_hygiene", extra={"detail": warning})
    return create_app(AppContainer(Settings.from_env()))


app = build_app()
