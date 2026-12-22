"""Databricks Jobs (SPEC Z3.3, Phase 3): the GET-only read client, the adapter, the runs/repair executor and the
write-access check, against a simulated workspace (tests.fakes.databricks; shapes from the documentation, not yet
recorded from a real workspace)."""

import ast
import inspect
from datetime import UTC, datetime

import httpx
import pytest

import actions.databricks_actions as dbx_actions
import adapters.databricks.client as dbx_client
from actions.databricks_actions import (ActionClientViolation, DatabricksActionClient, RepairRunBody,
                                        build_databricks_executor, check_write_access)
from adapters.base.interfaces import AdapterError
from adapters.databricks.adapter import DatabricksJobsAdapter, output_text
from adapters.databricks.client import DatabricksAuthError, DatabricksReadClient, ReadOnlyViolation, numeric_id
from adapters.databricks.schemas import RunState, orchestration_state
from api.platforms import driver_for, platforms
from core.evidence.conventions import (BASIS_INFERRED, CAUSE_CLEARED_BASIS, CAUSE_CLEARED_CANDIDATE, CONCURRENCY,
                                       SHARED_RESOURCE, TRIAGE_MARKERS)
from core.models import ExecutionMode
from core.models.enums import ActionType, RecoveryScope
from core.models.reads import ReadRequest, ReadStatus
from core.models.remediation import PlanTarget, TaskInstanceRef
from core.remediation.selector import select_action
from tests.factories import automatable_plan
from tests.fakes.databricks import JOB_ID, MIN, RUN_ID, T0, FakeDatabricks, task

NOW = datetime(2026, 10, 9, 0, 30, tzinfo=UTC)


def adapter_for(fake: FakeDatabricks) -> DatabricksJobsAdapter:
    return DatabricksJobsAdapter(DatabricksReadClient(fake.client()), clock=lambda: NOW)


def req(**kw) -> ReadRequest:
    return ReadRequest(pipeline_id=str(JOB_ID), execution_id=str(RUN_ID), **kw)


def live_plan(tasks=(("load_gold", 1, "failed"), ("publish_summary", 1, "upstream_failed")), **kw):
    kw.setdefault("execution_mode", ExecutionMode.LIVE)
    return automatable_plan(
        target=PlanTarget(dag_id=str(JOB_ID), dag_run_id=str(RUN_ID), task_id="load_gold"),
        task_instances_to_clear=[TaskInstanceRef(task_id=t, try_number=n, observed_state=s) for t, n, s in tasks], **kw)


# ---------------------------------------------------------------- read side is GET only (I29)


def test_read_client_refuses_every_non_get_request_before_it_is_sent():
    fake = FakeDatabricks()
    client = DatabricksReadClient(fake.client())
    for method, path in [("POST", "/api/2.2/jobs/runs/repair"), ("POST", "/api/2.2/jobs/run-now"),
                         ("DELETE", "/api/2.2/jobs/runs/delete"), ("PATCH", "/api/2.0/permissions/jobs/9001")]:
        with pytest.raises(ReadOnlyViolation):
            client._http.request(method, path)
    assert fake.requests == []


def test_read_client_module_calls_only_get():
    calls = {node.func.attr for node in ast.walk(ast.parse(inspect.getsource(dbx_client)))
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
             and node.func.attr in {"get", "post", "put", "patch", "delete", "request", "send", "stream"}}
    assert calls <= {"get"}


def test_ids_must_be_positive_integers():
    assert numeric_id("9001", "job_id") == 9001
    for bad in ("0", "-1", "9001/../x", "1e3", True, None, "", "12345678901234567890"):
        with pytest.raises(ValueError):
            numeric_id(bad, "job_id")


@pytest.mark.parametrize(("state", "expected"), [
    ({"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}, "success"),
    ({"life_cycle_state": "TERMINATED", "result_state": "FAILED"}, "failed"),
    ({"life_cycle_state": "TERMINATED", "result_state": "TIMEDOUT"}, "failed"),
    ({"life_cycle_state": "TERMINATED", "result_state": "UPSTREAM_FAILED"}, "upstream_failed"),
    ({"life_cycle_state": "TERMINATED", "result_state": "UPSTREAM_CANCELED"}, "upstream_failed"),
    ({"life_cycle_state": "TERMINATED", "result_state": "CANCELED"}, "canceled"),
    ({"life_cycle_state": "TERMINATED", "result_state": "EXCLUDED"}, "skipped"),
    ({"life_cycle_state": "TERMINATED", "result_state": "SUCCESS_WITH_FAILURES"}, "success_with_failures"),
    ({"life_cycle_state": "RUNNING"}, "running"),
    ({"life_cycle_state": "PENDING"}, "queued"),
    ({"life_cycle_state": "INTERNAL_ERROR"}, "failed"),
    ({"life_cycle_state": "SOMETHING_NEW"}, "unknown"),
    ({"life_cycle_state": "TERMINATED", "result_state": "SOMETHING_NEW"}, "unknown"),
])
def test_state_mapping(state, expected):
    assert orchestration_state(RunState.model_validate(state)) == expected


def test_a_401_on_a_read_is_an_auth_error_without_the_response_text():
    fake = FakeDatabricks()
    fake.status_override[("GET", "/api/2.2/jobs/runs/get")] = 401
    with pytest.raises(DatabricksAuthError) as err:
        DatabricksReadClient(fake.client()).get_run(RUN_ID)
    assert "secret detail" not in str(err.value)


# ---------------------------------------------------------------- adapter


def test_snapshot_feeds_the_selector_the_failed_task_and_its_cascade_only():
    snapshot = adapter_for(FakeDatabricks()).get_run_snapshot(str(JOB_ID), str(RUN_ID))
    assert snapshot.run_state == "failed"
    states = {t.task_id: (t.state, t.try_number) for t in snapshot.task_instances}
    assert states["load_gold"] == ("failed", 1) and states["publish_summary"] == ("upstream_failed", 1)
    selection = select_action(snapshot)
    assert selection.action_type is ActionType.RETRY_FAILED_TASK
    assert selection.recovery_scope is RecoveryScope.FAILED_TASK
    assert sorted(t.task_id for t in selection.task_instances_to_clear) == ["load_gold", "publish_summary"]


def test_a_run_of_another_job_is_unreadable_never_another_jobs_state():
    with pytest.raises(AdapterError):
        adapter_for(FakeDatabricks()).get_run_snapshot("9002", str(RUN_ID))


def test_run_output_is_plain_text_with_the_connection_reset_signal():
    result = adapter_for(FakeDatabricks()).get_run_output(req(task_id="load_gold"))
    assert result.status is ReadStatus.AVAILABLE
    log = result.evidence[0]
    assert "\x1b[" not in log.value["excerpt"] and "Connection reset by peer" in log.value["excerpt"]
    assert log.metadata[TRIAGE_MARKERS] == {} or isinstance(log.metadata[TRIAGE_MARKERS], dict)
    assert any(e.category.value == "STACK_TRACE" for e in result.evidence)


def test_output_text_keeps_a_triage_marker_and_drops_colour_codes():
    text = output_text("boom", "\x1b[31mTraceback\x1b[0m\n[triage] target_write=none_confirmed", None)
    assert "\x1b" not in text and "[triage] target_write=none_confirmed" in text


def test_run_history_shares_compute_as_inferred_and_reads_no_overlap():
    fake = FakeDatabricks()
    items = {e.metadata.get("key", e.source): e for e in adapter_for(fake).get_run_history(req(task_id="load_gold")).evidence}
    by_source = {e.source: e for e in items.values()}
    active = next(e for e in by_source.values() if e.source.endswith(":active"))
    assert active.metadata[CONCURRENCY] == "NONE_CONFIRMED"
    shared = next(e for e in by_source.values() if e.source.endswith(":shared_compute"))
    assert shared.metadata[CAUSE_CLEARED_CANDIDATE] is True
    assert shared.metadata[CAUSE_CLEARED_BASIS] == BASIS_INFERRED
    assert shared.reliability.value == "MEDIUM"
    assert "serverless" in shared.metadata[SHARED_RESOURCE]
    assert [t["task_key"] for t in shared.value["later_successes"]] == ["check_reachable"]
    assert fake.mutating == []


def test_a_later_success_never_confirms_a_fix_on_databricks():
    fake = FakeDatabricks()
    fake.add_run(5002, "SUCCESS", start=T0 + 30 * MIN, tasks=[
        task("load_gold", 6103, "SUCCESS", start=T0 + 31 * MIN, end=T0 + 32 * MIN)])
    later = next(e for e in adapter_for(fake).get_run_history(req(task_id="load_gold")).evidence
                 if ":runs_since:" in e.source)
    assert later.metadata[CAUSE_CLEARED_CANDIDATE] is False
    assert later.value["not_counted"][0]["reason"].startswith("date unreadable")


def test_poller_reads_only_failed_runs_and_waits_for_a_running_one():
    fake = FakeDatabricks()
    adapter = adapter_for(fake)
    found = adapter.failed_tasks_since(datetime(2026, 10, 8, tzinfo=UTC))
    assert [(f["pipeline_id"], f["execution_id"], f["task_id"]) for f in found] == [("9001", "5001", "load_gold")]
    payloads = adapter.run_failure_payloads("9001", "5001", found)
    assert payloads and payloads[0]["dag_id"] == "9001" and payloads[0]["task_id"] == "load_gold"
    fake.runs[RUN_ID]["state"] = {"life_cycle_state": "RUNNING"}
    assert adapter.run_failure_payloads("9001", "5001", found) is None
    event = adapter.normalize_failure(payloads[0])
    assert (event.platform, event.pipeline_id, event.execution_id, event.attempt_number) == ("databricks", "9001",
                                                                                             "5001", 1)


def test_onboarding_lists_jobs_and_task_kinds_without_suggesting_answers():
    adapter = adapter_for(FakeDatabricks())
    jobs, skipped, more = adapter.list_dag_summaries()
    assert [j["pipeline_id"] for j in jobs] == ["9001"] and skipped == 0 and more is False
    found = adapter.pipeline("9001")
    assert found["task_ids"][:3] == ["extract", "transform", "load_gold"]
    assert set(found["task_operators"].values()) == {"notebook_task"}
    assert adapter.pipeline("not-a-job") is None and adapter.pipeline("424242") is None
    assert adapter.task_graph("9001")["check_reachable"] == ["load_gold"]


# ---------------------------------------------------------------- write side: the action client and executor


def test_action_client_refuses_everything_but_its_four_requests():
    fake = FakeDatabricks()
    client = DatabricksActionClient(fake.client())
    for method, path in [("POST", "/api/2.2/jobs/run-now"), ("POST", "/api/2.2/jobs/runs/cancel"),
                         ("POST", "/api/2.2/jobs/runs/delete"), ("POST", "/api/2.2/jobs/update"),
                         ("PUT", "/api/2.0/permissions/jobs/9001"), ("PATCH", "/api/2.0/permissions/jobs/9001"),
                         ("GET", "/api/2.2/jobs/runs/get-output"), ("GET", "/api/2.0/permissions/jobs/9001/x")]:
        with pytest.raises(ActionClientViolation):
            client._http.request(method, path)
    assert fake.requests == []


def test_repair_body_pins_every_expansion_flag_and_takes_no_parameters():
    body = RepairRunBody(run_id=RUN_ID, rerun_tasks=["load_gold"])
    assert body.payload() == {"run_id": RUN_ID, "rerun_tasks": ["load_gold"], "rerun_all_failed_tasks": False,
                              "rerun_dependent_tasks": False}
    for bad in ({"rerun_dependent_tasks": True}, {"rerun_all_failed_tasks": True}, {"job_parameters": {"a": "b"}},
                {"notebook_params": {"a": "b"}}, {"rerun_tasks": []}, {"rerun_tasks": ["../x"]}):
        with pytest.raises(ValueError):
            RepairRunBody(**{"run_id": RUN_ID, "rerun_tasks": ["load_gold"], **bad})


def test_dry_run_plan_sends_nothing():
    fake = FakeDatabricks()
    outcome = build_databricks_executor(fake.client()).dispatch(live_plan(execution_mode=ExecutionMode.DRY_RUN))
    assert outcome.sent is False and fake.requests == []


def test_live_repair_sends_exactly_the_enumerated_tasks_once():
    fake = FakeDatabricks()
    outcome = build_databricks_executor(fake.client()).dispatch(live_plan())
    assert outcome.accepted and outcome.listing_matches_plan
    assert [(r.method, r.url.path) for r in fake.requests] == [("GET", "/api/2.2/jobs/runs/get"),
                                                               ("POST", "/api/2.2/jobs/runs/repair")]
    assert fake.repair_bodies == [{"run_id": RUN_ID, "rerun_tasks": ["load_gold", "publish_summary"],
                                   "rerun_all_failed_tasks": False, "rerun_dependent_tasks": False}]
    assert outcome.raw_response["repair_id"] == 7001


def test_a_second_repair_carries_the_latest_repair_id():
    fake = FakeDatabricks()
    run = fake.runs[RUN_ID]
    run["repair_history"].append({"type": "REPAIR", "id": 6999, "task_run_ids": [6103]})
    build_databricks_executor(fake.client()).dispatch(live_plan())
    assert fake.repair_bodies[0]["latest_repair_id"] == 6999


@pytest.mark.parametrize("change", ["task_succeeded", "new_failure", "try_moved", "other_job", "run_not_failed"])
def test_preflight_difference_repairs_nothing(change):
    fake = FakeDatabricks()
    run = fake.runs[RUN_ID]
    tasks = {t["task_key"]: t for t in run["tasks"]}
    if change == "task_succeeded":
        tasks["load_gold"]["state"]["result_state"] = "SUCCESS"
    elif change == "new_failure":
        tasks["extract"]["state"]["result_state"] = "FAILED"
    elif change == "try_moved":
        tasks["load_gold"]["attempt_number"] = 1
    elif change == "other_job":
        run["job_id"] = 9002
    else:
        run["state"] = {"life_cycle_state": "RUNNING"}
    outcome = build_databricks_executor(fake.client()).dispatch(live_plan())
    assert outcome.accepted is False and outcome.sent is False
    assert fake.mutating == []


@pytest.mark.parametrize("status", [401, 403])
def test_write_credentials_rejected_on_preflight_repair_nothing(status):
    fake = FakeDatabricks()
    fake.status_override[("GET", "/api/2.2/jobs/runs/get")] = status
    outcome = build_databricks_executor(fake.client()).dispatch(live_plan())
    assert outcome.credentials_rejected == status and outcome.sent is False and fake.mutating == []


def test_a_timeout_after_sending_is_ambiguous_and_never_resent():
    fake = FakeDatabricks()
    fake.raise_on[("POST", "/api/2.2/jobs/runs/repair")] = httpx.ReadTimeout("slow")
    outcome = build_databricks_executor(fake.client()).dispatch(live_plan())
    assert outcome.ambiguous is True and outcome.accepted is False
    assert len(fake.mutating) == 1


def test_a_refused_connection_is_not_sent():
    fake = FakeDatabricks()
    fake.raise_on[("POST", "/api/2.2/jobs/runs/repair")] = httpx.ConnectError("refused")
    outcome = build_databricks_executor(fake.client()).dispatch(live_plan())
    assert outcome.sent is False and outcome.ambiguous is False


def test_a_rejected_repair_reports_only_the_error_code():
    fake = FakeDatabricks()
    fake.status_override[("POST", "/api/2.2/jobs/runs/repair")] = 400
    outcome = build_databricks_executor(fake.client()).dispatch(live_plan())
    assert outcome.accepted is False and "PERMISSION_DENIED" in outcome.detail
    assert "secret detail" not in outcome.detail


# ---------------------------------------------------------------- write-access check (Z3.2), read-only


def test_write_check_verifies_can_manage_run_with_gets_only():
    fake = FakeDatabricks()
    result = check_write_access(fake.client(), str(JOB_ID))
    assert result.status == "verified"
    assert {r.method for r in fake.requests} == {"GET"}


def test_write_check_accepts_a_group_grant():
    fake = FakeDatabricks()
    fake.permissions[JOB_ID]["access_control_list"] = [
        {"group_name": "etl-operators", "all_permissions": [{"permission_level": "CAN_MANAGE_RUN"}]}]
    fake.me["groups"] = [{"display": "etl-operators"}]
    assert check_write_access(fake.client(), str(JOB_ID)).status == "verified"


def test_write_check_refuses_a_view_only_identity():
    fake = FakeDatabricks()
    fake.permissions[JOB_ID]["access_control_list"] = [
        {"user_name": "triage-writer@example.com", "all_permissions": [{"permission_level": "CAN_VIEW"}]}]
    assert check_write_access(fake.client(), str(JOB_ID)).status == "refused"


@pytest.mark.parametrize(("status", "expected"), [(401, "refused"), (403, "not_verified"), (500, "not_verified")])
def test_write_check_failures(status, expected):
    fake = FakeDatabricks()
    fake.status_override[("GET", f"/api/2.0/permissions/jobs/{JOB_ID}")] = status
    result = check_write_access(fake.client(), str(JOB_ID))
    assert result.status == expected and "secret detail" not in result.detail
    assert fake.mutating == []


def test_action_module_has_one_mutating_call():
    posts = [node for node in ast.walk(ast.parse(inspect.getsource(dbx_actions)))
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
             and node.func.attr in {"post", "put", "patch", "delete", "request", "send", "stream"}]
    assert len(posts) == 1 and posts[0].func.attr == "post"


# ---------------------------------------------------------------- driver


def test_databricks_is_a_listed_platform_with_its_own_driver():
    assert {"platform": "databricks", "label": "Databricks Jobs", "api_versions": ["2.2"]} in platforms()
    assert driver_for("databricks").read_only_posts == frozenset()


def test_read_check_verifies_with_one_get():
    fake = FakeDatabricks()
    http = fake.client()
    result = driver_for("databricks").read_check(http, "", None, request_timeout=5, deadline=12,
                                                 monotonic=lambda: 0.0, set_timeouts=True, detect=True,
                                                 password_auth=False)
    assert result["status"] == "verified" and result["api_version"] == "2.2"
    assert [(r.method, r.url.path) for r in fake.requests] == [("GET", "/api/2.2/jobs/list")]


@pytest.mark.parametrize(("status", "reason", "outcome"), [(401, "rejected", "refused"), (403, "forbidden", "refused"),
                                                           (404, "not_found", "not_checked"),
                                                           (503, "server_error", "not_checked")])
def test_read_check_failures_are_fixed_reasons(status, reason, outcome):
    fake = FakeDatabricks()
    fake.status_override[("GET", "/api/2.2/jobs/list")] = status
    result = driver_for("databricks").read_check(fake.client(), "", None, request_timeout=5, deadline=12,
                                                 monotonic=lambda: 0.0, set_timeouts=True, detect=True,
                                                 password_auth=False)
    assert (result["reason"], result["status"]) == (reason, outcome)
    assert "secret detail" not in result["detail"]
