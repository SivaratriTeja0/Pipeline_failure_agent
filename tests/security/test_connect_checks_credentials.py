"""Connect Airflow checks the read credentials when they are saved (new-user improvements, Stage 2).

Airflow 2 serves /health and /version without authentication, so the check also lists one DAG, which needs the read
account. GET only, through the read client (SPEC B4, I9). Like the write-access check (B4):
- 401 or 403: refused with the reason; nothing is saved, audited as connected, or changed;
- Airflow unreachable or answering oddly: saved, with the reason shown, so a later Test can confirm;
- replacing the read credentials is checked the same way: a refused replacement changes nothing (same credential
  version, no plan blocked); Test uses the same check.
Credentials never appear in any response.
"""

import httpx
import pytest

from core.models.enums import AuditEventType
from tests.integration.test_guided_fix import GUIDED_READER, guided_api

NEW_READER = {"username": "ravi-reader-2", "password": GUIDED_READER["password"] + "-rotated"}  # fake test data


def connect(api, creds=GUIDED_READER, who="human-engineer"):
    return api.post("/airflow-connections", who=who, json={
        "name": "Second Airflow", "base_url": "http://fake-airflow", "environment": "production", **creds})


def put_read(api, cid, creds=NEW_READER, who="human-engineer"):
    body = {"username": None, "password": None, "token": None, **creds}
    return api.client.put(f"/airflow-connections/{cid}/read-credentials", headers=api.h(who), json=body)


def reading(api, status=None, error=None):
    """Make every read client the connection service builds from now on answer ``status`` (or raise ``error``)."""
    original = api.container.connections._http

    def http(base_url, creds, *, write):
        if write:
            return original(base_url, creds, write=write)

        def handler(request):
            if error is not None:
                raise error
            return httpx.Response(status, json={"title": "Forbidden" if status == 403 else "Unauthorized"})
        return httpx.Client(base_url=base_url, transport=httpx.MockTransport(handler))
    api.container.connections._http = http
    api.container.connections._runtimes.clear()


def connected_events(api):
    return [e for e in api.container.audit_store.all() if e.event_type is AuditEventType.AIRFLOW_CONNECTED]


def test_connect_checks_the_credentials_with_one_authenticated_get_and_says_so():
    api, _ = guided_api(live=False)
    before = len(api.state.request_log)
    created = connect(api)
    assert created.status_code == 201, created.text
    check = created.json()["read_check"]
    assert check["ok"] is True and check["airflow_version"]
    assert "can read DAGs" in check["detail"]
    sent = api.state.request_log[before:]
    assert sent and {r.method for r in sent} == {"GET"}  # SPEC I9: nothing but GET
    assert any(r.path.endswith("/dags") for r in sent)  # the authenticated read, not only /health or /version
    assert GUIDED_READER["password"] not in created.text


@pytest.mark.parametrize("status", [401, 403])
def test_refused_credentials_are_not_saved(status):
    api, _ = guided_api(live=False)
    conns_before, events_before = api.get("/airflow-connections").json(), len(connected_events(api))
    reading(api, status=status)
    refused = connect(api)
    assert refused.status_code == 422, refused.text
    assert f"Airflow refused the read credentials ({status})" in refused.text and "Nothing was saved" in refused.text
    assert api.get("/airflow-connections").json() == conns_before
    assert len(connected_events(api)) == events_before
    for value in GUIDED_READER.values():
        assert value not in refused.text


def test_a_read_reference_to_an_unset_variable_is_refused_at_connect_and_nothing_is_saved():
    """SPEC B4: a reference is checked when it is saved; one naming a variable that is not set fails closed with the
    variable name as the reason, and nothing is sent to Airflow."""
    api, _ = guided_api(live=False, env={"CREDENTIAL_ENV_READ_NAMES": "UNSET_READ_TOKEN"})
    conns_before, sent_before = api.get("/airflow-connections").json(), len(api.state.request_log)
    refused = connect(api, creds={"username": None, "password": None, "token": "env:UNSET_READ_TOKEN"})
    assert refused.status_code == 422 and "UNSET_READ_TOKEN" in refused.text and "not set" in refused.text
    assert api.get("/airflow-connections").json() == conns_before
    assert len(api.state.request_log) == sent_before


@pytest.mark.parametrize("error", [httpx.ConnectError("refused"), httpx.ReadTimeout("slow")])
def test_an_unreachable_airflow_is_saved_with_the_reason(error):
    api, _ = guided_api(live=False)
    reading(api, error=error)
    created = connect(api)
    assert created.status_code == 201, created.text
    check = created.json()["read_check"]
    assert check["ok"] is False and "not checked" in check["detail"] and "Test" in check["detail"]
    assert created.json()["connection_id"] in {c["connection_id"] for c in api.get("/airflow-connections").json()}


def test_a_server_error_is_saved_with_the_reason():
    api, _ = guided_api(live=False)
    reading(api, status=500)
    created = connect(api)
    assert created.status_code == 201 and created.json()["read_check"]["ok"] is False


@pytest.mark.parametrize("status", [401, 403])
def test_the_test_button_uses_the_same_check(status):
    api, cid = guided_api(live=False)
    assert api.post(f"/airflow-connections/{cid}/test", who="human-engineer").json()["ok"] is True
    reading(api, status=status)
    result = api.post(f"/airflow-connections/{cid}/test", who="human-engineer").json()
    assert result["ok"] is False and f"Airflow refused the read credentials ({status})" in result["detail"]


@pytest.mark.parametrize("status", [401, 403])
def test_a_refused_read_replacement_changes_nothing(status):
    api, cid = guided_api(live=False)
    triage = api.triage()
    assert triage.status_code == 201, triage.text
    incident_id = triage.json()["incident_id"]
    plan_before = api.plan(incident_id)["plan"]
    stored_before = api.container.connections._stored(cid).read_secret
    version_before = api.container.connections.view(cid).credential_version
    reading(api, status=status)
    refused = put_read(api, cid)
    assert refused.status_code == 422 and "Nothing was changed" in refused.text
    assert api.container.connections._stored(cid).read_secret == stored_before
    assert api.container.connections.view(cid).credential_version == version_before
    plan_after = api.plan(incident_id)["plan"]
    assert plan_after["execution_status"] == plan_before["execution_status"]
    assert plan_after["approval_status"] == plan_before["approval_status"]
    for value in NEW_READER.values():
        assert value not in refused.text


def test_a_read_replacement_that_cannot_be_checked_is_saved_with_the_reason():
    api, cid = guided_api(live=False)
    version_before = api.container.connections.view(cid).credential_version
    reading(api, error=httpx.ConnectError("down"))
    replaced = put_read(api, cid)
    assert replaced.status_code == 200, replaced.text
    assert replaced.json()["read_check"]["ok"] is False
    assert replaced.json()["credential_version"] == version_before + 1


def test_a_working_read_replacement_reports_the_check():
    api, cid = guided_api(live=False)
    replaced = put_read(api, cid)
    assert replaced.status_code == 200, replaced.text
    assert replaced.json()["read_check"]["ok"] is True
