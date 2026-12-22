"""SPEC Z3.2 (Phase 2): connections name their platform; platform-specific work sits behind one driver.

- GET /platforms lists the supported platforms; POST /platform-connections takes a platform and refuses one with no driver,
  saving nothing;
- the platform is stored, returned and filtered on; /airflow-connections stays as an alias for one release, creating
  only Airflow connections, and every per-connection endpoint is served under both prefixes with the same roles;
- a database at schema version 4 is refused, and the README's step to version 5 keeps its connections as Airflow;
- a read client sends GET, and POST only to its platform's fixed read-only list (I29).
"""

from datetime import datetime, timezone

import httpx
import pytest
from fastapi.routing import APIRoute
from sqlalchemy import text

from adapters.base.read_only import ReadOnlyRequestRefused, read_only_guard
from api.platforms import DRIVERS, UnknownPlatformError, driver_for
from core.config import ConfigurationError
from core.models.enums import AuditEventType
from core.models.guided import AirflowConnectionView
from database.repository import ConnectionRepository, Database
from database.schema import SCHEMA_VERSION
from tests import store_backend
from tests.api_helpers import LIVE_READER, build_api as _build_api
from tests.integration.test_guided_fix import KEY
from tests.integration.test_ownership_and_schema import readme_upgrade_statements, reopenable_url, snapshot, start

BODY = {"name": "Demo Airflow", "base_url": "http://fake-airflow", "environment": "development", **LIVE_READER}


def build_api():
    return _build_api(env={"SECRETS_ENCRYPTION_KEY": KEY})


# ---------------------------------------------------------------- API


def test_platforms_lists_airflow_and_databricks_with_their_api_versions_and_needs_sign_in():
    api = build_api()
    assert api.get("/platforms", who=None).status_code == 401
    assert api.get("/platforms", who="human-viewer").json() == [
        {"platform": "airflow", "label": "Apache Airflow", "api_versions": ["v1", "v2"]},
        {"platform": "databricks", "label": "Databricks Jobs", "api_versions": ["2.2"]}]


def test_a_connection_stores_returns_and_filters_on_its_platform():
    api = build_api()
    created = api.post("/platform-connections", who="human-engineer", json={**BODY, "platform": "airflow"})
    assert created.status_code == 201, created.text
    assert created.json()["platform"] == "airflow"
    cid = created.json()["connection_id"]
    assert [c["connection_id"] for c in api.get("/platform-connections?platform=airflow").json()] == [cid]
    assert api.get("/platform-connections?platform=databricks").json() == []
    assert [c["connection_id"] for c in api.get("/airflow-connections").json()] == [cid]
    assert api.container.connections.repo.get(cid).view.platform == "airflow"
    [event] = [e for e in api.container.audit.events(f"connection:{cid}")
               if e.event_type is AuditEventType.AIRFLOW_CONNECTED]
    assert event.payload["platform"] == "airflow"


def test_a_connection_defaults_to_airflow_on_both_paths():
    api = build_api()
    for path in ("/platform-connections", "/airflow-connections"):
        created = api.post(path, who="human-engineer", json={**BODY, "name": path})
        assert created.status_code == 201, created.text
        assert created.json()["platform"] == "airflow"


def test_an_unknown_platform_is_refused_and_nothing_is_saved_or_sent():
    api = build_api()
    mark = len(api.state.request_log)
    refused = api.post("/platform-connections", who="human-engineer", json={**BODY, "platform": "glue"})
    assert refused.status_code == 422 and "not supported (supported: airflow, databricks)" in refused.text
    assert api.get("/platform-connections").json() == [] and len(api.state.request_log) == mark
    alias = api.post("/airflow-connections", who="human-engineer", json={**BODY, "platform": "databricks"})
    assert alias.status_code == 422 and "POST /platform-connections" in alias.text
    with pytest.raises(UnknownPlatformError):
        driver_for("glue")


def test_every_per_connection_endpoint_is_served_under_both_prefixes_with_the_same_roles():
    api = build_api()
    paths = {(r.path, m) for r in api.client.app.routes if isinstance(r, APIRoute) for m in r.methods}
    old = {(p, m) for p, m in paths if p.startswith("/airflow-connections/")}
    assert old and {(p.replace("/airflow-connections/", "/platform-connections/", 1), m) for p, m in old} <= paths

    cid = api.post("/platform-connections", who="human-engineer", json=BODY).json()["connection_id"]
    for prefix in ("/platform-connections", "/airflow-connections"):
        dags = api.get(f"{prefix}/{cid}/dags", who="human-viewer")
        assert dags.status_code == 200 and dags.json()["total"] == 2
        # writing credentials is HUMAN ADMIN only, under either prefix
        refused = api.client.put(f"{prefix}/{cid}/write-credentials", headers=api.h("human-engineer"),
                                 json={"username": "writer", "password": "writer-password-example"})
        assert refused.status_code == 403


# ---------------------------------------------------------------- schema version 5 (README step)


def test_a_version_4_database_is_refused_and_the_readme_step_keeps_its_connections_as_airflow(tmp_path):
    url = reopenable_url(tmp_path)
    db = Database(url)
    store_backend.track(db)
    ConnectionRepository(db).save(AirflowConnectionView(
        connection_id="conn-00000000abcd", name="Legacy", base_url="https://airflow.example", environment="production",
        read_auth="basic", created_by="ravi", created_at=datetime(2026, 11, 1, tzinfo=timezone.utc)), "env:READER")
    with db.engine.begin() as conn:
        conn.execute(text("ALTER TABLE airflow_connections DROP COLUMN platform"))
        conn.execute(text("UPDATE schema_version SET version = 4, customer_id = 'acme'"))
    db.engine.dispose()
    before = snapshot(url, tmp_path)
    with pytest.raises(ConfigurationError) as err:
        start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    assert "schema version 4" in str(err.value) and f"needs version {SCHEMA_VERSION}" in str(err.value)
    assert snapshot(url, tmp_path) == before  # refused, and nothing changed

    db = Database(url)
    store_backend.track(db)
    with db.engine.begin() as conn:
        for statement in readme_upgrade_statements(4, "acme"):
            conn.execute(text(statement))
    db.engine.dispose()
    container = start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    assert container.connections.repo.get("conn-00000000abcd").view.platform == "airflow"


# ---------------------------------------------------------------- read-only requests (I29)


def request(method: str, path: str) -> httpx.Request:
    return httpx.Request(method, f"https://platform.example{path}")


def test_I29_a_read_client_sends_get_and_post_only_to_its_listed_read_only_endpoints():
    guard = read_only_guard([r"/subscriptions/[a-z0-9-]+/queryActivityRuns"])
    guard(request("GET", "/anything"))
    guard(request("POST", "/subscriptions/abc-123/queryActivityRuns"))
    for method, path in [("POST", "/subscriptions/abc-123/createRun"), ("POST", "/subscriptions/abc-123/queryActivityRunsX"),
                         ("POST", "/x/subscriptions/abc-123/queryActivityRuns"),
                         ("PUT", "/subscriptions/abc-123/queryActivityRuns"),
                         ("DELETE", "/subscriptions/abc-123/queryActivityRuns"), ("PATCH", "/anything")]:
        with pytest.raises(ReadOnlyRequestRefused):
            guard(request(method, path))


def test_I29_with_no_list_a_read_client_sends_only_get_and_a_catch_all_list_is_refused():
    guard = read_only_guard()
    guard(request("GET", "/api/v1/dags"))
    with pytest.raises(ReadOnlyRequestRefused):
        guard(request("POST", "/api/v1/dags/~/dagRuns/~/taskInstances/list"))
    for catch_all in (".*", "/?", "", "/.+", "/[^?]*"):
        with pytest.raises(ValueError):
            read_only_guard([catch_all])


def test_I29_airflow_reads_only_with_get():
    assert DRIVERS["airflow"].read_only_posts == frozenset()


def test_a_databricks_connection_at_the_fake_airflow_address_is_refused_and_nothing_is_sent():
    """FAKE AIRFLOW is Airflow only: a Databricks connection is never mapped to it (SPEC B5, Z3.2)."""
    api = build_api()
    mark = len(api.state.request_log)
    refused = api.post("/platform-connections", who="human-engineer", json={**BODY, "platform": "databricks"})
    assert refused.status_code == 422
    assert api.get("/platform-connections").json() == [] and len(api.state.request_log) == mark
