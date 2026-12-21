"""A-01: an older API process (e.g. Phase 6 code still running) is recognised and explained, instead of the
bare "API refused (404): Not Found" that Connect a platform and Failed Runs used to show."""

import sys
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api.routes import API_VERSION
from tests.api_helpers import build_api

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "frontend"))
from api_client import EXPECTED_API_VERSION, ApiError, TriageApi, version_warning  # noqa: E402

DEMO = {"X-Demo-Principal": "demo-engineer"}


def phase6_like_api() -> FastAPI:
    """Stands in for a pre-Phase-7 build: older routes work, /health has no api_version, no /airflow-connections."""
    app = FastAPI()

    @app.get("/health")
    def health():
        return {"status": "ok", "banners": {}}

    @app.get("/pipelines")
    def pipelines():
        return []

    return app


def test_ui_and_api_agree_on_the_version():
    assert EXPECTED_API_VERSION == API_VERSION


def test_stale_api_is_detected_and_explained():
    api = TriageApi("http://api", demo_principal="demo-engineer", http=TestClient(phase6_like_api(), base_url="http://api"))
    assert api.get("/pipelines") == []
    with pytest.raises(ApiError) as caught:
        api.get("/airflow-connections")
    exc = caught.value
    assert exc.route_missing and exc.path == "/airflow-connections"
    message = exc.describe("http://localhost:8000")
    assert "no route /airflow-connections" in message and "older build" in message and "Restart the API" in message
    warning = version_warning(api.health(), "http://localhost:8000")
    assert warning is not None and "does not report a version" in warning


def test_current_api_reports_its_version_and_has_the_phase7_routes():
    built = build_api()
    api = TriageApi("http://testserver", token=built.tokens["alice"], http=built.client)
    health = api.health()
    assert health["api_version"] == API_VERSION and version_warning(health, "x") is None
    assert isinstance(api.get("/airflow-connections"), list)


def test_a_missing_resource_is_not_mistaken_for_a_missing_route():
    built = build_api()
    api = TriageApi("http://testserver", token=built.tokens["alice"], http=built.client)
    with pytest.raises(ApiError) as caught:
        api.get("/triage/inc-does-not-exist")
    exc = caught.value
    assert exc.status == 404 and not exc.route_missing
    assert exc.describe("x").startswith("API refused (404): no report for incident")


def test_a_different_version_is_reported():
    assert "reports version 0.6.0" in version_warning({"api_version": "0.6.0"}, "http://api")
