"""SPEC Part X, deleting a connection (I28): DELETE /airflow-connections/{id}, HUMAN ADMIN only, audited.

In one transaction the credentials, fingerprint and write check are wiped, LLM consent is removed, the name and URLs
are blanked (the row keeps only its id and a deleted marker), its pipelines are unregistered with their declarations,
and every unexecuted plan of those pipelines is BLOCKED. Refused with 409 while a plan of its pipelines is QUEUED,
RUNNING or UNCERTAIN."""

import json

import pytest
from sqlalchemy import select

from actions.store import revalidated
from core.models.enums import (ApprovalStatus, AuditEventType, ExecutionStatus, IncidentState, PrincipalType, Role)
from database.models import (AirflowConnectionCredentialRow, AirflowConnectionRow, AirflowConnectionWebRow, Base,
                             CheckTaskDeclarationRow, FlagRow, IdempotencyDeclarationRow, PipelineRow)
from tests.api_helpers import LIVE_READER, LIVE_WRITER, build_api, pid

DECLARATION = {"same_final_state": True, "no_external_side_effects": True}


def live_with_pending_plan():
    api = build_api(live=True)
    incident_id, view = api.hero_plan()  # imported through Connect a platform, write access verified, plan pending
    cid = api.connection_id
    assert api.client.put(f"/airflow-connections/{cid}/llm-consent", headers=api.h("human-admin"),
                          json={"llm_consent": True}).status_code == 200
    assert api.client.put(f"/airflow-connections/{cid}/web-url", headers=api.h("human-admin"),
                          json={"web_url": "https://airflow-web.customer.example"}).status_code == 200
    declared = api.post("/pipelines/sales_etl/tasks/load/idempotency-declaration", who="human-engineer",
                        json=DECLARATION)
    assert declared.status_code == 201, declared.text
    return api, cid, incident_id, view["plan"]["remediation_id"]


def delete(api, cid, who="human-admin"):
    return api.client.delete(f"/airflow-connections/{cid}", headers=api.h(who))


def snapshot(api) -> dict[str, list[dict]]:
    with api.container.db.engine.connect() as conn:
        return {t.name: [dict(r) for r in conn.execute(select(t)).mappings()] for t in Base.metadata.sorted_tables}


def test_delete_connection_wipes_credentials_and_blocks_unexecuted_plans():
    api, cid, incident_id, plan_id = live_with_pending_plan()
    requests_before = len(api.state.request_log)
    response = delete(api, cid)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["connection_id"] == cid and body["pipelines_unregistered"] == ["sales_etl"]
    assert body["plans_blocked"] == [plan_id]

    with api.container.db.session() as s:
        row = s.get(AirflowConnectionRow, cid)
        assert row is not None  # the id stays, so it is never reused
        assert (row.name, row.base_url, row.read_secret, row.write_secret) == ("", "", "", None)
        assert row.read_auth == "deleted"
        assert s.get(AirflowConnectionWebRow, cid) is None
        state = s.get(AirflowConnectionCredentialRow, cid).data
        assert state.get("write_check") is None
        assert s.get(FlagRow, f"llm_consent:{cid}") is None
        assert s.get(PipelineRow, "sales_etl") is None
        assert not list(s.scalars(select(IdempotencyDeclarationRow).where(IdempotencyDeclarationRow.pipeline_id == "sales_etl")))
        assert not list(s.scalars(select(CheckTaskDeclarationRow).where(CheckTaskDeclarationRow.pipeline_id == "sales_etl")))

    outside_audit = json.dumps({k: v for k, v in snapshot(api).items() if k != "audit_events"}, default=str)
    for planted in (*LIVE_READER.values(), *LIVE_WRITER.values(), "airflow.customer.example", "airflow-web.customer"):
        assert planted not in outside_audit, planted

    plan = api.container.store.get_plan(plan_id)
    assert plan.execution_status is ExecutionStatus.BLOCKED and plan.block_reason == "connection deleted"
    assert api.container.store.get_incident(incident_id).state is IncidentState.BLOCKED

    assert cid not in [c["connection_id"] for c in api.get("/airflow-connections").json()]
    assert api.get(f"/triage/{incident_id}").status_code == 200  # its history stays readable
    for method, path in (("put", "write-credentials"), ("put", "read-credentials"), ("put", "llm-consent"),
                         ("put", "web-url"), ("post", "test"), ("post", "test-write"), ("get", "dags")):
        r = getattr(api.client, method)(f"/airflow-connections/{cid}/{path}", headers=api.h("human-admin"),
                                       **({} if method == "get" else {"json": {}}))
        assert r.status_code in (404, 422), (path, r.status_code)
    assert delete(api, cid).status_code == 404  # already deleted
    view = api.get(f"/incidents/{incident_id}/remediation").json()["plans"][0]
    approve = api.post(f"/remediation/{plan_id}/approve", json=api.approval_body(view))
    assert approve.status_code in (404, 409), approve.text
    assert len(api.state.request_log) == requests_before  # nothing was sent to Airflow by any of this

    # A later import starts from nothing: no 409 for the old registration, no declarations carried over.
    api.connection_id, api.write_verified = None, False
    api.connect_live("sales_etl")
    assert api.get("/pipelines/sales_etl").json()["connection_id"] == api.connection_id != cid
    with api.container.db.session() as s:
        assert not list(s.scalars(select(IdempotencyDeclarationRow).where(IdempotencyDeclarationRow.pipeline_id == "sales_etl")))


@pytest.mark.parametrize("who", [pid(PrincipalType.HUMAN, Role.ENGINEER), pid(PrincipalType.HUMAN, Role.APPROVER),
                                 pid(PrincipalType.HUMAN, Role.VIEWER), pid(PrincipalType.SERVICE, Role.ADMIN), None])
def test_delete_connection_admin_only_and_audited(who):
    api, cid, _, _ = live_with_pending_plan()
    before = snapshot(api)
    refused = delete(api, cid, who=who)
    assert refused.status_code in (401, 403), refused.text
    assert snapshot(api) == before

    assert delete(api, cid).status_code == 200
    [event] = [e for e in api.container.audit_store.all() if e.event_type is AuditEventType.CONNECTION_DELETED]
    assert event.incident_id == f"connection:{cid}"
    assert event.payload["by"] == "human-admin" and event.payload["connection_id"] == cid
    assert event.payload["pipelines_unregistered"] == ["sales_etl"] and len(event.payload["plans_blocked"]) == 1
    text = json.dumps(event.payload)
    for planted in (*LIVE_READER.values(), *LIVE_WRITER.values(), "airflow.customer.example"):
        assert planted not in text


@pytest.mark.parametrize("status", [ExecutionStatus.QUEUED, ExecutionStatus.RUNNING, ExecutionStatus.UNCERTAIN])
def test_delete_connection_refused_while_a_plan_is_in_flight(status):
    api, cid, _, plan_id = live_with_pending_plan()
    store = api.container.store
    plan = store.get_plan(plan_id)
    store.save_plan(revalidated(plan, approval_status=ApprovalStatus.APPROVED, execution_status=status,
                                action_execution_id="exec-in-flight"))
    before = snapshot(api)
    refused = delete(api, cid)
    assert refused.status_code == 409 and "in flight" in refused.text, refused.text
    assert snapshot(api) == before  # nothing wiped, nothing blocked, nothing audited


def test_an_incident_of_a_deleted_connection_can_still_be_closed():
    """SPEC Part X: closing sends nothing to Airflow, so it stays available; every other action is refused."""
    api, cid, incident_id, _ = live_with_pending_plan()
    assert delete(api, cid).status_code == 200
    requests_before = len(api.state.request_log)
    for path in ("solution", "progress", "remediation", "evidence-view", "reports", "audit"):  # every page still opens
        assert api.get(f"/incidents/{incident_id}/{path}").status_code == 200, path
    solution = api.get(f"/incidents/{incident_id}/solution").json()
    assert solution["connection_deleted"] is True and solution["can_diagnose_again"] is False
    viewer = api.post(f"/incidents/{incident_id}/manual-close", who=pid(PrincipalType.HUMAN, Role.VIEWER),
                      json={"note": "gone"})
    assert viewer.status_code == 403
    refused = api.post(f"/incidents/{incident_id}/fix-applied", who="human-engineer", json={"note": "fixed"})
    assert refused.status_code in (404, 409), refused.text
    closed = api.post(f"/incidents/{incident_id}/manual-close", who="human-engineer",
                      json={"note": "the Airflow connection was removed"})
    assert closed.status_code == 200 and closed.json()["incident_state"] == "RESOLVED", closed.text
    events = [e.event_type for e in api.container.audit_store.for_incident(incident_id)]
    assert AuditEventType.MANUAL_CLOSE in events
    assert len(api.state.request_log) == requests_before  # nothing was sent to Airflow
