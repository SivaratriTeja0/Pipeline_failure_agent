"""Every response of an endpoint that needs authentication carries Cache-Control: no-store, set by the API itself
(not only by a proxy in front of it): incidents, plans, audit trails, principals and one-time passwords must never be
kept by a browser or an intermediate cache. That includes refusals (401, 403, 404, 422). /health needs no sign-in."""

from tests.api_helpers import build_api


def test_authenticated_responses_are_never_stored():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    incident = api.triage().json()["incident_id"]
    for path in ("/me", "/pipelines", f"/triage/{incident}", f"/incidents/{incident}/audit", "/reports",
                 "/principals"):
        response = api.get(path, who="human-admin")
        assert response.status_code == 200, (path, response.text)
        assert response.headers.get("cache-control") == "no-store", path
    created = api.post("/principals", who="human-admin", json={"principal_id": "dora", "roles": ["VIEWER"]})
    assert created.status_code == 201 and created.headers.get("cache-control") == "no-store"  # one-time password


def test_refusals_are_never_stored_either():
    api = build_api()
    for response in (api.client.get("/pipelines"),                      # 401
                     api.get("/principals", who="human-viewer"),       # 403
                     api.get("/triage/inc-000000000000"),              # 404
                     api.post("/auth/login", who=None, json={})):      # 422
        assert response.status_code in (401, 403, 404, 422), response.status_code
        assert response.headers.get("cache-control") == "no-store", response.status_code


def test_health_needs_no_sign_in_and_is_not_marked():
    api = build_api()
    response = api.client.get("/health")
    assert response.status_code == 200 and "no-store" not in response.headers.get("cache-control", "")
