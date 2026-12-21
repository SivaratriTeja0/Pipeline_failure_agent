"""SPEC Part P (healing checklist): GET /pipelines/{id}/healing-checklist lists every item healing needs, each done or
missing with who does it, computed by the same code as the healing setup request (Part Q). It is read-only, and a
complete checklist never makes a plan executable: approval, policy and the live re-check still decide (L5-L7, I22)."""

from core.models.enums import PrincipalType, Role
from tests.api_helpers import build_api, pid
from tests.integration.test_servers_start import api_server, app_for  # noqa: F401 - api_server is a fixture

KEYS = ["server_live", "healing_enabled", "not_halted", "imported", "write_access", "pipeline_switch",
        "allowed_actions", "approvers"]
DIAGNOSE_AGAIN = "An incident diagnosed before everything here was done must be diagnosed again"


def checklist(api, pipeline_id="sales_etl", who="alice"):
    response = api.get(f"/pipelines/{pipeline_id}/healing-checklist", who=who)
    assert response.status_code == 200, response.text
    return response.json()


def by_key(view):
    return {item["key"]: item for item in view["items"]}


def test_each_item_is_done_or_missing_with_who_does_it():
    api = build_api()  # DEMO MODE, DRY_RUN, HEALING_ENABLED=true; registered without a connection
    assert api.register(healing=False).status_code == 201
    view = checklist(api)
    assert [item["key"] for item in view["items"]] == KEYS
    items = by_key(view)
    assert items["server_live"]["state"] == "missing" and items["server_live"]["who"] == "operator"
    assert items["healing_enabled"]["state"] == "done" and items["healing_enabled"]["who"] == "operator"
    assert items["not_halted"]["state"] == "done" and items["not_halted"]["who"] == "HUMAN ADMIN"
    assert items["imported"]["state"] == "missing" and "Connect a platform" in items["imported"]["who"]
    assert items["write_access"]["state"] == "waiting" and "imported" in items["write_access"]["detail"]
    assert items["pipeline_switch"]["state"] == "missing" and items["pipeline_switch"]["who"] == "HUMAN ADMIN"
    assert items["allowed_actions"]["state"] == "done" and items["approvers"]["state"] == "done"
    assert all(item["label"] and item["who"] for item in view["items"])
    assert view["complete"] is False
    assert DIAGNOSE_AGAIN in view["note"] and "never makes a plan executable" in view["note"]


def test_the_checklist_and_the_healing_setup_request_agree():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    view = checklist(api)
    request = api.post("/pipelines/sales_etl/healing-setup-request", who="human-engineer", json={})
    assert request.status_code == 201, request.text
    assert [i["missing"] for i in view["items"] if i["state"] == "missing"] == request.json()["missing"]


def test_each_task_shows_its_declaration_or_the_marker_checked_at_diagnosis():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    declared = api.post("/pipelines/sales_etl/tasks/load/idempotency-declaration", who="human-engineer",
                        json={"same_final_state": True, "no_external_side_effects": True})
    assert declared.status_code in (200, 201), declared.text
    tasks = {t["task_id"]: t for t in checklist(api)["tasks"]}
    assert set(tasks) == {"extract", "load", "publish"}
    assert tasks["load"]["state"] == "declared" and tasks["load"]["who"] == "ENGINEER"
    assert "human-engineer" in tasks["load"]["detail"]
    for task in ("extract", "publish"):
        assert tasks[task]["state"] == "at_diagnosis" and "[triage]" in tasks[task]["detail"]


def test_the_checklist_is_read_only_and_needs_a_signed_in_principal():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    assert api.client.get("/pipelines/sales_etl/healing-checklist").status_code == 401
    before_reg = api.container.repo.get_pipeline("sales_etl")
    before_audit = len(api.container.audit_store.all())
    for who in (pid(PrincipalType.HUMAN, Role.VIEWER), pid(PrincipalType.SERVICE, Role.VIEWER), "alice"):
        checklist(api, who=who)
    for method in ("POST", "PUT", "PATCH", "DELETE"):
        assert api.client.request(method, "/pipelines/sales_etl/healing-checklist",
                                  headers=api.h("human-admin"), json={"done": True}).status_code == 405
    assert api.container.repo.get_pipeline("sales_etl") == before_reg
    assert len(api.container.audit_store.all()) == before_audit
    assert api.get("/pipelines/no_such_pipeline/healing-checklist").status_code == 404


def test_a_complete_checklist_never_makes_an_earlier_plan_executable():
    api = build_api(live=True)
    assert api.register(healing=False).status_code == 201, "healing off at diagnosis"
    triaged = api.triage()
    assert triaged.status_code == 201, triaged.text
    view = api.plan(triaged.json()["incident_id"])
    assert api.register(healing=True).status_code in (200, 201)
    done = checklist(api)
    assert done["complete"] is True and all(i["state"] == "done" for i in done["items"]), done["items"]
    approval = api.post(f"/remediation/{view['plan']['remediation_id']}/approve",
                        who=pid(PrincipalType.HUMAN, Role.APPROVER), json=api.approval_body(view))
    assert approval.status_code == 409, approval.text  # I22: healing turned on after the diagnosis
    assert api.state.clears() == []  # nothing was cleared in Airflow


def test_the_pipelines_page_shows_the_checklist_and_offers_nothing_to_tick(api_server):
    url, _ = api_server
    at = app_for(url, "Pipelines")
    [panel] = [e for e in at.expander if e.label.startswith("Healing checklist")]
    text = " ".join(m.value for m in panel.markdown) + " ".join(c.value for c in panel.caption)
    assert "The server runs in LIVE" in text and "who: operator" in text  # DEMO MODE runs in DRY_RUN
    assert "never makes a plan executable" in text and "diagnosed again" in text
    assert not panel.button and not panel.checkbox and not panel.toggle  # it only shows
