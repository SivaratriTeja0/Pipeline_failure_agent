"""Phase 3 hero through the API (SPEC Z3.3, Z3.4), against a simulated Databricks workspace (tests.fakes.databricks;
shapes from the documentation, not recorded): connect a Databricks connection, save and verify write access, import
the job, diagnose the failed run, approve the exact plan, repair in LIVE, verify, resolve. Plus the refusals that
must hold on Databricks as on Airflow: DRY_RUN repairs nothing, and a world that changed blocks."""

from typing import Any

from core.models.enums import AuditEventType
from tests.api_helpers import IMPORT_ANSWER, LISTED, build_api, public_resolver
from tests.healing_helpers import LIVE_ENV
from tests.fakes.databricks import BASE, JOB_ID, RUN_ID, FakeDatabricks

READER = {"token": "dapi-reader-example-0000"}
WRITER = {"token": "dapi-writer-example-1111"}
JOB = str(JOB_ID)
TASKS = ("extract", "transform", "load_gold", "publish_summary", "check_reachable")
# The owner's answers: every step overwrites its own date, so running it again gives the same result
ANSWER = {**IMPORT_ANSWER, "writes": "overwrite"}


def setup(*, live: bool = True, auto_finish: bool | None = True) -> tuple[Any, FakeDatabricks, str]:
    fake = FakeDatabricks()
    fake.auto_finish = auto_finish
    api = build_api(live=live, url_resolver=public_resolver, connection_transport=fake.transport(),
                    env={"AUTO_REGISTER_PIPELINES": "false", "POLLER_ENABLED": "false",
                         "SECRETS_ENCRYPTION_KEY": LIVE_ENV["SECRETS_ENCRYPTION_KEY"]})
    created = api.post("/platform-connections", who="human-engineer", json={
        "platform": "databricks", "name": "Sandbox workspace", "base_url": BASE, "environment": "sandbox", **READER})
    assert created.status_code == 201, created.text
    cid = created.json()["connection_id"]
    assert created.json()["platform"] == "databricks" and created.json()["api_version"] == "2.2"
    saved = api.client.put(f"/platform-connections/{cid}/write-credentials", headers=api.h("human-admin"),
                           json={"username": None, "password": None, **WRITER})
    assert saved.status_code == 200, saved.text
    dags = {d["pipeline_id"]: d["task_ids"] for d in api.get(f"/platform-connections/{cid}/dags").json()["dags"]}
    assert set(dags[JOB]) == set(TASKS)
    imported = api.post(f"/platform-connections/{cid}/pipelines", who="human-engineer",
                        json={"pipeline_id": JOB, "answers": {t: ANSWER for t in TASKS}})
    assert imported.status_code == 201, imported.text
    reg = api.get(f"/pipelines/{JOB}").json()
    body = {k: reg[k] for k in ("pipeline_id", "pipeline_name", "platform", "environment", "task_policies")}
    body.update(healing_enabled=True, allowed_actions=["RETRY_FAILED_TASK", "RETRY_FAILED_DAG_RUN"],
                approver_ids=LISTED)
    assert api.post("/pipelines/register", who="human-admin", json=body).status_code == 201
    if live:
        checked = api.post(f"/platform-connections/{cid}/test-write", who="human-admin")
        assert checked.status_code == 200 and checked.json()["status"] == "verified", checked.text
    return api, fake, cid


def diagnose(api: Any) -> tuple[str, dict[str, Any]]:
    # the payload the poller and the Diagnose button build from Databricks' own records (GET only)
    runtime = api.container.connections.runtime(api.container.repo.get_pipeline(JOB).connection_id)
    failure = runtime.adapter.failure_payload(JOB, str(RUN_ID), "load_gold")
    assert failure["end_date"] and failure["try_number"] == 1
    response = api.post("/triage", json={"pipeline_id": JOB, "failure": failure})
    assert response.status_code == 201, response.text
    incident_id = response.json()["incident_id"]
    return incident_id, api.plan(incident_id)


def test_databricks_hero_repairs_exactly_the_approved_tasks_and_resolves():
    api, fake, _cid = setup()
    incident_id, view = diagnose(api)
    plan = view["plan"]
    assert plan["remediation_class"] == "AUTOMATABLE", plan
    assert plan["target"] == {"dag_id": JOB, "dag_run_id": str(RUN_ID), "task_id": "load_gold"}
    assert sorted(t["task_id"] for t in plan["task_instances_to_clear"]) == ["load_gold", "publish_summary"]
    assert fake.mutating == []  # diagnosis sends nothing but GET

    approved = api.post(f"/remediation/{plan['remediation_id']}/approve", json=api.approval_body(view))
    assert approved.status_code == 200, approved.text
    assert [(r.method, r.url.path) for r in fake.mutating] == [("POST", "/api/2.2/jobs/runs/repair")]
    assert fake.repair_bodies == [{"run_id": RUN_ID, "rerun_tasks": ["load_gold", "publish_summary"],
                                   "rerun_all_failed_tasks": False, "rerun_dependent_tasks": False}]
    incident = api.get(f"/triage/{incident_id}").json()
    assert incident["incident_state"] == "RESOLVED", incident["incident_state"]
    events = [e.event_type for e in api.container.audit.events(incident_id)]
    for expected in (AuditEventType.APPROVAL_GRANTED, AuditEventType.LIVE_STATE_REVALIDATED,
                     AuditEventType.EXECUTION_DISPATCHED, AuditEventType.VERIFICATION_PASSED,
                     AuditEventType.INCIDENT_RESOLVED):
        assert expected in events, expected


def test_dry_run_repairs_nothing_on_databricks():
    api, fake, _cid = setup(live=False)
    _incident_id, view = diagnose(api)
    plan = view["plan"]
    assert plan["execution_mode"] == "DRY_RUN" and plan["remediation_class"] == "AUTOMATABLE"
    approved = api.post(f"/remediation/{plan['remediation_id']}/approve", json=api.approval_body(view))
    assert approved.status_code == 200, approved.text
    assert api.get(f"/remediation/{plan['remediation_id']}").json()["plan"]["executed"] is False
    assert fake.mutating == []


def test_a_run_repaired_by_someone_else_after_approval_is_blocked_and_not_repaired_again():
    api, fake, _cid = setup(auto_finish=None)
    incident_id, view = diagnose(api)
    # someone repairs load_gold in the Databricks UI before the approval is executed
    for t in fake.runs[RUN_ID]["tasks"]:
        if t["task_key"] == "load_gold":
            t["attempt_number"] = 1
            t["run_id"] = 6103
    approved = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", json=api.approval_body(view))
    assert approved.status_code in (200, 409), approved.text
    assert fake.mutating == []
    assert api.get(f"/triage/{incident_id}").json()["incident_state"] == "BLOCKED"


def test_a_recovery_that_fails_again_is_not_resolved():
    api, fake, _cid = setup(auto_finish=False)
    incident_id, view = diagnose(api)
    api.post(f"/remediation/{view['plan']['remediation_id']}/approve", json=api.approval_body(view))
    assert len(fake.mutating) == 1
    assert api.get(f"/triage/{incident_id}").json()["incident_state"] != "RESOLVED"
