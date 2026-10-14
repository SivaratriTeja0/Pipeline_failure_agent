"""Phase 1.2 (guard 2), SPEC B4 write-access check: in LIVE only, saving write access (or Test write access) asks
Airflow, as the write user, for one clearTaskInstances preview with dry_run=true. Airflow changes nothing.

- 401/403 refuses the save and stores nothing new;
- no imported pipeline, no DAG run, or Airflow unreachable: saved, marked not verified, with the reason;
- DRY_RUN sends nothing but GET (I9): saved, marked not verified in DRY_RUN;
- the request always has dry_run=true and reset_dag_runs=false, fixed in code; nothing in Airflow changes;
- every check is audited without credentials.
"""

import inspect

import httpx
import pytest
from pydantic import ValidationError

from actions.airflow_actions import WriteAccessCheckBody, check_write_access
from core.models.enums import AuditEventType
from tests.integration.test_guided_fix import guided_api

WRITER = {"username": "ravi-writer-2", "password": "writer-password-789"}  # check-no-secrets: allow (fake test data)


def put_write(api, cid, creds=WRITER, who="human-admin"):
    body = {"username": None, "password": None, "token": None, **creds}
    return api.client.put(f"/airflow-connections/{cid}/write-credentials", headers=api.h(who), json=body)


def check_requests(api):
    return [r for r in api.state.request_log if r.method == "POST" and r.path.endswith("/clearTaskInstances")]


def connected_events(api, cid):
    return [e for e in api.container.audit_store.for_incident(f"connection:{cid}")
            if e.event_type is AuditEventType.AIRFLOW_CONNECTED and "write_check" in e.payload]


def answering(api, status=None, error=None):
    """Make the connection's write client answer every request with ``status`` (or raise ``error``)."""
    original = api.container.connections._http

    def http(base_url, creds, *, write):
        if not write:
            return original(base_url, creds, write=write)

        def handler(request):
            if error is not None:
                raise error
            return httpx.Response(status, json={"title": "Forbidden" if status == 403 else "Unauthorized"})
        return httpx.Client(base_url=base_url, transport=httpx.MockTransport(handler))
    api.container.connections._http = http


def test_live_save_sends_one_dry_run_preview_as_the_write_user_and_changes_nothing():
    api, cid = guided_api(live=True)
    tis_before = [dict(t) for t in api.state.task_instances]
    sent_before = len(check_requests(api))
    saved = put_write(api, cid)
    assert saved.status_code == 200, saved.text
    assert saved.json()["write_check"]["status"] == "verified"
    new = check_requests(api)[sent_before:]
    assert len(new) == 1
    body = new[0].body
    assert body["dry_run"] is True and body["reset_dag_runs"] is False and body["only_failed"] is True
    assert not any(body[k] for k in ("include_upstream", "include_downstream", "include_future", "include_past"))
    assert api.state.clears() == [] and api.state.task_instances == tis_before
    event = connected_events(api, cid)[-1]
    assert event.payload["write_check"]["status"] == "verified"
    assert WRITER["password"] not in str(event.payload) and WRITER["username"] not in str(event.payload)


@pytest.mark.parametrize("status", [401, 403])
def test_a_refused_check_refuses_the_save_and_keeps_the_stored_write_access(status):
    api, cid = guided_api(live=True)
    stored_before = api.container.connections._stored(cid).write_secret
    answering(api, status=status)
    refused = put_write(api, cid)
    assert refused.status_code == 422 and str(status) in refused.text
    assert WRITER["password"] not in refused.text
    assert api.container.connections._stored(cid).write_secret == stored_before
    assert connected_events(api, cid)[-1].payload["write_check"]["status"] == "refused"


def test_airflow_unreachable_saves_marked_not_verified():
    api, cid = guided_api(live=True)
    answering(api, error=httpx.ConnectError("refused"))
    saved = put_write(api, cid)
    assert saved.status_code == 200 and saved.json()["write_check"]["status"] == "not_verified"
    assert "unreachable" in saved.json()["write_check"]["detail"].lower()


def test_no_imported_pipeline_saves_marked_not_verified():
    api, cid = guided_api(live=True)  # guided_api saved write access before importing the pipeline
    first = connected_events(api, cid)[0].payload["write_check"]
    assert first["status"] == "not_verified" and "pipeline" in first["detail"]


def test_dry_run_mode_sends_nothing_but_get_and_marks_not_verified():
    api, cid = guided_api(live=False)
    before = len(api.state.request_log)
    saved = put_write(api, cid)
    assert saved.status_code == 200
    assert saved.json()["write_check"]["status"] == "not_verified"
    assert "DRY_RUN" in saved.json()["write_check"]["detail"]
    assert all(r.method == "GET" for r in api.state.request_log[before:])


def test_test_write_access_is_human_admin_only_and_runs_the_same_check():
    api, cid = guided_api(live=True)
    assert api.post(f"/airflow-connections/{cid}/test-write", who="human-engineer").status_code == 403
    sent_before = len(check_requests(api))
    result = api.post(f"/airflow-connections/{cid}/test-write", who="human-admin")
    assert result.status_code == 200 and result.json()["status"] == "verified"
    assert len(check_requests(api)) == sent_before + 1 and api.state.clears() == []


def test_the_check_can_only_ever_send_dry_run_true():
    with pytest.raises(ValidationError):
        WriteAccessCheckBody(dry_run=False, dag_run_id="manual__x", task_ids=["load"])
    with pytest.raises(ValidationError):
        WriteAccessCheckBody(reset_dag_runs=True, dag_run_id="manual__x", task_ids=["load"])
    assert "dry_run" not in inspect.signature(check_write_access).parameters
    assert WriteAccessCheckBody(dag_run_id="manual__x", task_ids=["load"]).dry_run is True
