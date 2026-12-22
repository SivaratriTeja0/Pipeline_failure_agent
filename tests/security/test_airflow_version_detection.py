"""Connect a platform detects whether it talks to Airflow 2 (REST API v1) or Airflow 3 (v2) from its read-credential
check; a manual choice is asked for only when detection fails.

Detection runs first in the check, GET only, through the same guarded client and within the same per-request
timeout and deadline: GET /api/v2/version, then /api/v1/version. An API is identified by a 200 whose version has the
matching major version (3.x for v2, 2.x for v1), or by a 401 or 403 (the API exists and wants credentials). Anything
else is inconclusive. When both are inconclusive and no version was chosen, Connect is refused with the reason
``version_unknown`` and nothing is saved; the UI then offers Airflow 2 or Airflow 3. A chosen version is used when
detection fails, accepted when detection agrees, and refused when detection finds the other version.
"""

import httpx
import pytest

from core.models.enums import AuditEventType
from tests.integration.test_guided_fix import GUIDED_READER, guided_api

UNKNOWN = "could not tell whether this is Airflow 2 or Airflow 3: choose one and connect again"


def connect(api, api_version=None, who="human-engineer"):
    body = {"name": "Detected Airflow", "base_url": "http://fake-airflow", "environment": "production",
            **GUIDED_READER}
    if api_version is not None:
        body["api_version"] = api_version
    return api.post("/airflow-connections", who=who, json=body)


def reading(api, handler):
    """Every read client the connection service builds from now on answers through ``handler``; returns the log."""
    seen: list[httpx.Request] = []

    def respond(request):
        seen.append(request)
        return handler(request)
    original = api.container.connections._http

    def http(base_url, creds, *, write):
        if write:
            return original(base_url, creds, write=write)
        return httpx.Client(base_url=base_url, transport=httpx.MockTransport(respond), timeout=60)
    api.container.connections._http = http
    api.container.connections._runtimes.clear()
    return seen


def airflow(major: int, *, version_status: int = 200, version: str | None = None):
    """A minimal Airflow 2 (v1 API) or Airflow 3 (v2 API): every other API prefix answers 404."""
    prefix = "/api/v1" if major == 2 else "/api/v2"
    health = "/health" if major == 2 else "/monitor/health"

    def handler(request):
        p = request.url.path
        if not p.startswith(prefix):
            return httpx.Response(404, json={"detail": "Not Found"})
        if p == f"{prefix}/version":
            if version_status != 200:
                return httpx.Response(version_status, json={"title": "no"})
            return httpx.Response(200, json={"version": version or ("2.10.5" if major == 2 else "3.3.2")})
        if p == f"{prefix}{health}":
            return httpx.Response(200, json={"metadatabase": {"status": "healthy"}, "scheduler": {"status": "healthy"}})
        if p == f"{prefix}/dags":
            return httpx.Response(200, json={"dags": [{"dag_id": "sales_etl"}], "total_entries": 1})
        return httpx.Response(404, json={})
    return handler


def paths(seen):
    return [r.url.path for r in seen]


# ---------------------------------------------------------------- detected


def test_the_fake_airflow_is_detected_as_airflow_2():
    api, _ = guided_api(live=False)
    created = connect(api)
    assert created.status_code == 201, created.text
    assert created.json()["api_version"] == "v1"
    check = created.json()["read_check"]
    assert check["api_version"] == "v1" and check["api_version_source"] == "detected"


def test_airflow_3_is_detected_and_no_v1_request_is_sent():
    api, _ = guided_api(live=False)
    seen = reading(api, airflow(3))
    created = connect(api)
    assert created.status_code == 201, created.text
    assert created.json()["api_version"] == "v2" and created.json()["read_check"]["status"] == "verified"
    # detection's version answer is reused: /version is asked once
    assert paths(seen) == ["/api/v2/version", "/api/v2/monitor/health", "/api/v2/dags"]
    assert {r.method for r in seen} == {"GET"}


def test_airflow_2_is_detected_after_v2_answers_404():
    api, _ = guided_api(live=False)
    seen = reading(api, airflow(2))
    created = connect(api)
    assert created.status_code == 201 and created.json()["api_version"] == "v1"
    assert paths(seen)[:2] == ["/api/v2/version", "/api/v1/version"]


@pytest.mark.parametrize("status", [401, 403])
def test_a_401_or_403_identifies_the_api_and_the_check_then_refuses(status):
    api, _ = guided_api(live=False)
    reading(api, airflow(3, version_status=status))
    refused = connect(api)
    assert refused.status_code == 422 and refused.json()["detail"].endswith("Nothing was saved.")
    assert "Airflow 2 or Airflow 3" not in refused.text  # detected: it is the credentials that were refused


def test_a_version_whose_major_does_not_match_its_api_is_inconclusive():
    api, _ = guided_api(live=False)
    reading(api, airflow(3, version="2.10.5"))  # /api/v2 claiming Airflow 2: not trusted
    refused = connect(api)
    assert refused.status_code == 422 and refused.json() == {"detail": f"{UNKNOWN}. Nothing was saved.",
                                                             "reason": "version_unknown"}


# ---------------------------------------------------------------- detection fails: a manual choice


@pytest.mark.parametrize("handler", [
    lambda r: httpx.Response(404, json={}),                                    # no Airflow API at this URL
    lambda r: (_ for _ in ()).throw(httpx.ConnectError("down")),               # unreachable
    lambda r: httpx.Response(200, text="<html>some other web app</html>"),     # not an Airflow version
    lambda r: httpx.Response(302, headers={"Location": "/login"}),             # a redirect (never followed)
])
def test_without_a_choice_a_failed_detection_refuses_saves_nothing_and_asks_for_a_choice(handler):
    api, _ = guided_api(live=False)
    before = api.get("/airflow-connections").json()
    seen = reading(api, handler)
    refused = connect(api)
    assert refused.status_code == 422
    assert refused.json() == {"detail": f"{UNKNOWN}. Nothing was saved.", "reason": "version_unknown"}
    assert api.get("/airflow-connections").json() == before
    assert len(seen) <= 2 and {r.method for r in seen} <= {"GET"}
    event = [e for e in api.container.audit_store.all() if e.event_type is AuditEventType.CONNECTION_CHECKED][-1]
    assert event.payload["result"] == "refused" and event.payload["reason"] == "version_unknown"


@pytest.mark.parametrize("chosen", ["v1", "v2"])
def test_with_a_choice_a_failed_detection_uses_the_choice(chosen):
    api, _ = guided_api(live=False)

    def down(request):
        raise httpx.ConnectError("down")
    reading(api, down)
    created = connect(api, api_version=chosen)
    assert created.status_code == 201, created.text
    assert created.json()["api_version"] == chosen
    check = created.json()["read_check"]
    assert check["api_version_source"] == "chosen" and check["reason"] == "unreachable"


def test_a_choice_that_agrees_with_detection_is_accepted():
    api, _ = guided_api(live=False)
    reading(api, airflow(3))
    created = connect(api, api_version="v2")
    assert created.status_code == 201 and created.json()["read_check"]["api_version_source"] == "detected"


@pytest.mark.parametrize("major, chosen, detected", [(3, "v1", 3), (2, "v2", 2)])
def test_a_choice_that_contradicts_detection_is_refused(major, chosen, detected):
    api, _ = guided_api(live=False)
    before = api.get("/airflow-connections").json()
    reading(api, airflow(major))
    refused = connect(api, api_version=chosen)
    assert refused.status_code == 422
    assert refused.json()["detail"] == (f"this Airflow answered as Airflow {detected}, not the version chosen: leave "
                                        "the version to be detected. Nothing was saved.")
    assert refused.json()["reason"] == "version_mismatch"
    assert api.get("/airflow-connections").json() == before


def test_an_unsupported_version_is_refused_as_before():
    api, _ = guided_api(live=False)
    refused = connect(api, api_version="v3")
    assert refused.status_code == 422 and "not supported" in refused.text


# ---------------------------------------------------------------- the same limits


def test_detection_requests_fit_inside_the_same_deadline():
    api, _ = guided_api(live=False)
    clock = {"t": 0.0}
    api.container.connections._monotonic = lambda: clock["t"]
    handler = airflow(3)

    def slow(request):
        clock["t"] += 7  # every request takes 7 s: detection (7) + health (14) > 12 s before the DAG listing
        return handler(request)
    seen = reading(api, slow)
    created = connect(api)
    assert created.status_code == 201
    assert created.json()["api_version"] == "v2" and created.json()["read_check"]["reason"] == "timeout"
    assert paths(seen) == ["/api/v2/version", "/api/v2/monitor/health"]  # the DAG listing was never sent
    assert set(seen[0].extensions["timeout"].values()) == {5.0}
    assert all(t <= 5.0 + 1e-6 for t in seen[1].extensions["timeout"].values())  # 12 - 7 = 5 s left


def test_read_replacement_and_test_use_the_saved_version_without_detecting():
    api, cid = guided_api(live=False)
    seen = reading(api, airflow(2))
    assert api.post(f"/airflow-connections/{cid}/test", who="human-engineer").json()["status"] == "verified"
    assert "/api/v2/version" not in paths(seen)
