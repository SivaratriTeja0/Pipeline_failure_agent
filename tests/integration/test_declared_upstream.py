"""Phase 2.6 (SPEC L1 as written): a declared upstream dependency whose run for the same date has since succeeded is
DIRECT cause-cleared evidence, so an upstream failure can be proposed for an approved rerun.

Declared means: an upstream task in the DAG's own graph, or a dependency the owner declared at registration
(``upstream_dependencies``). "Same date" compares like with like: logical_date with logical_date, else run_after
with run_after (Airflow's ExternalTaskSensor default). Every other gate still applies: rerun safety, remediation
confidence, policy, approval and live re-validation. Nothing undeclared is read, and the reads are GET only.
"""

import pytest

from core.evidence.conventions import BASIS_DIRECT, CAUSE_CLEARED_BASIS, CAUSE_CLEARED_FOR, DECLARED_DEPENDENCY
from core.evidence.upstream import same_date_run
from core.remediation.fix_confirmation import RunDates
from tests.integration.test_guided_fix import RUN, diagnose, guided_api, set_error

SENSOR_TIMEOUT = ("airflow.exceptions.AirflowSensorTimeout: Sensor has timed out; run duration of 3600.12 seconds "
                  "exceeds the specified timeout of 3600.0.")
SAME_DATE = "2026-10-08T00:00:00+00:00"   # the failed run's logical date
AFTER_FAILURE = "2026-10-09T00:20:00+00:00"  # the failed attempt ended at 00:04:10


def upstream_api(*, declared: list[dict] | None, runs: list[dict], tis: list[dict] = ()):
    api, cid = guided_api()
    sales = next(d for d in api.state.dags if d["dag_id"] == "sales_etl")
    api.state.dags.append({**sales, "dag_id": "orders_etl",
                           "tasks": [{**sales["tasks"][0], "task_id": "export", "downstream_task_ids": []}]})
    for n, run in enumerate(runs):
        api.state.dag_runs.append({"dag_id": "orders_etl", "dag_run_id": f"scheduled__orders_{n}",
                                   "run_type": "scheduled", "external_trigger": False, "start_date": SAME_DATE, **run})
    for ti in tis:
        api.state.task_instances.append({"dag_id": "orders_etl", "task_id": "export", "map_index": -1,
                                         "try_number": 1, "max_tries": 0, "duration": 30.0, "hostname": "worker-1",
                                         "pool": "default_pool", "queue": "default", "operator": "PythonOperator",
                                         "start_date": SAME_DATE, **ti})
    load = next(t for t in api.state.task_instances if t["dag_run_id"] == RUN and t["task_id"] == "load")
    load.update(operator="ExternalTaskSensor", duration=3600.1)
    set_error(api, SENSOR_TIMEOUT)
    if declared is not None:
        reg = api.get("/pipelines/sales_etl").json()
        reg["upstream_dependencies"] = {"load": declared}
        r = api.post("/pipelines/register", who="human-admin", json=reg)
        assert r.status_code == 201, r.text
    return api


def triage(api) -> tuple[dict, list[dict]]:
    incident_id = diagnose(api)
    report = api.get(f"/triage/{incident_id}").json()
    upstream = [e for e in report["evidence"] if e["metadata"].get(DECLARED_DEPENDENCY)]
    return report, upstream


def cleared_ids(api, report) -> list[str]:
    plan = report.get("remediation_plan") or {}
    return plan.get("cause_cleared_evidence_ids") or []


def test_a_declared_upstream_dag_that_succeeded_for_the_same_date_is_direct_cause_cleared_evidence():
    api = upstream_api(declared=[{"dag_id": "orders_etl"}],
                       runs=[{"logical_date": SAME_DATE, "state": "success", "end_date": AFTER_FAILURE}])
    reads_before = len(api.state.request_log)
    report, upstream = triage(api)
    assert report["failure_category"] == "UPSTREAM_DEPENDENCY"
    [item] = upstream
    meta = item["metadata"]
    assert meta["cause_cleared_candidate"] is True and meta[CAUSE_CLEARED_BASIS] == BASIS_DIRECT
    assert meta[CAUSE_CLEARED_FOR] == ["UPSTREAM_DEPENDENCY"] and item["reliability"] == "HIGH"
    assert "orders_etl" in item["description"] and "logical_date" in item["description"]
    assert report["remediation_class"] == "AUTOMATABLE"
    assert item["evidence_id"] in cleared_ids(api, report)
    assert all(r.method == "GET" for r in api.state.request_log[reads_before:])
    assert api.state.clears() == []


def test_a_declared_upstream_task_counts_only_when_that_task_succeeded():
    ok = upstream_api(declared=[{"dag_id": "orders_etl", "task_id": "export"}],
                      runs=[{"logical_date": SAME_DATE, "state": "failed", "end_date": AFTER_FAILURE}],
                      tis=[{"dag_run_id": "scheduled__orders_0", "state": "success", "end_date": AFTER_FAILURE}])
    report, [item] = triage(ok)
    assert item["metadata"]["cause_cleared_candidate"] is True and "export" in item["description"]
    failed = upstream_api(declared=[{"dag_id": "orders_etl", "task_id": "export"}],
                          runs=[{"logical_date": SAME_DATE, "state": "failed", "end_date": AFTER_FAILURE}],
                          tis=[{"dag_run_id": "scheduled__orders_0", "state": "failed", "end_date": AFTER_FAILURE}])
    report, [item] = triage(failed)
    assert item["metadata"]["cause_cleared_candidate"] is False
    assert report["remediation_class"] != "AUTOMATABLE" or item["evidence_id"] not in cleared_ids(failed, report)


@pytest.mark.parametrize("runs, why", [
    ([{"logical_date": SAME_DATE, "state": "failed", "end_date": AFTER_FAILURE}], "failed"),
    ([{"logical_date": SAME_DATE, "state": "running", "end_date": None}], "running"),
    ([{"logical_date": "2026-10-07T00:00:00+00:00", "state": "success", "end_date": AFTER_FAILURE}], "no run"),
    ([{"logical_date": "2026-10-09T00:00:00+00:00", "state": "success", "end_date": AFTER_FAILURE}], "no run"),
    ([{"logical_date": None, "state": "success", "end_date": AFTER_FAILURE}], "no run"),
])
def test_no_same_date_success_means_no_cause_cleared_evidence_and_says_why(runs, why):
    api = upstream_api(declared=[{"dag_id": "orders_etl"}], runs=runs)
    report, [item] = triage(api)
    assert item["metadata"]["cause_cleared_candidate"] is False
    assert why in item["description"]
    assert item["evidence_id"] not in cleared_ids(api, report)


def test_a_same_date_success_before_the_failure_does_not_clear_it():
    api = upstream_api(declared=[{"dag_id": "orders_etl"}],
                       runs=[{"logical_date": SAME_DATE, "state": "success", "end_date": "2026-10-08T23:00:00+00:00"}])
    report, [item] = triage(api)
    assert item["evidence_id"] not in cleared_ids(api, report)


def test_an_undeclared_dag_is_never_read():
    api = upstream_api(declared=None,
                       runs=[{"logical_date": SAME_DATE, "state": "success", "end_date": AFTER_FAILURE}])
    report, upstream = triage(api)
    assert upstream == []
    assert not [r for r in api.state.request_log if "/dags/orders_etl" in r.path]


def test_an_unreadable_upstream_is_recorded_and_clears_nothing():
    api = upstream_api(declared=[{"dag_id": "billing_etl"}], runs=[])  # not visible in this Airflow
    report, [item] = triage(api)
    assert item["metadata"]["cause_cleared_candidate"] is False and "could not be read" in item["description"]
    assert report["status"] in ("COMPLETE", "INSUFFICIENT_EVIDENCE", "INCOMPLETE_UNGROUNDED")


@pytest.mark.parametrize("declared, message", [
    ({"load": [{"dag_id": "sales_etl"}]}, "own DAG"),
    ({"load": [{"dag_id": "orders etl"}]}, "dag_id"),
    ({"load": [{"dag_id": "orders_etl", "task_id": "x/y"}]}, "task_id"),
    ({"no such task!": [{"dag_id": "orders_etl"}]}, "task"),
    ({"load": [{"dag_id": f"dag_{n}"} for n in range(11)]}, "at most 10"),
])
def test_bad_declarations_are_refused_at_registration(declared, message):
    api, _ = guided_api()
    reg = api.get("/pipelines/sales_etl").json()
    reg["upstream_dependencies"] = declared
    r = api.post("/pipelines/register", who="human-admin", json=reg)
    assert r.status_code == 422 and message in r.text, r.text


# ------------------------------------------------------------------ same-date matching (like with like)


def rd(run_id, logical=None, run_after=None):
    from datetime import datetime
    parse = lambda v: None if v is None else datetime.fromisoformat(v)  # noqa: E731
    return RunDates(dag_run_id=run_id, logical_date=parse(logical), run_after=parse(run_after))


def test_same_date_compares_logical_dates_when_both_have_one():
    failed = rd("f", logical=SAME_DATE, run_after="2026-10-09T00:00:00+00:00")
    match = same_date_run(failed, [rd("a", logical="2026-10-07T00:00:00+00:00"), rd("b", logical=SAME_DATE)])
    assert match.run is not None and match.run.dag_run_id == "b" and match.date_source == "logical_date"


def test_same_date_falls_back_to_run_after_only_when_neither_has_a_logical_date():
    failed = rd("f", run_after="2026-10-09T00:00:00+00:00")
    assert same_date_run(failed, [rd("a", run_after="2026-10-09T00:00:00+00:00")]).date_source == "run_after"
    mixed = same_date_run(failed, [rd("a", logical="2026-10-09T00:00:00+00:00")])
    assert mixed.run is None and "no run" in mixed.reason


def test_a_tool_call_about_another_task_never_carries_the_incident_tasks_declarations():
    from core.models.pipeline import DeclaredDependency
    from core.models.reads import ReadRequest
    from tools.invoker import ToolInvoker

    api, _ = guided_api()
    invoker = ToolInvoker(api.container.adapters["airflow"])
    incident = ReadRequest(pipeline_id="sales_etl", execution_id=RUN, task_id="load",
                           declared_upstream=[DeclaredDependency(dag_id="orders_etl")])
    assert invoker._bind(incident, {}).declared_upstream == incident.declared_upstream
    assert invoker._bind(incident, {"task_id": "extract"}).declared_upstream == []


def test_reimporting_from_connect_airflow_keeps_the_declared_upstream_dependencies():
    from tests.integration.test_guided_fix import ANSWERS

    api, cid = guided_api()
    reg = api.get("/pipelines/sales_etl").json()
    reg["upstream_dependencies"] = {"load": [{"dag_id": "orders_etl"}]}
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    again = api.post(f"/airflow-connections/{cid}/pipelines", who="human-engineer",
                     json={"pipeline_id": "sales_etl", "answers": ANSWERS})
    assert again.status_code == 201, again.text
    assert api.get("/pipelines/sales_etl").json()["upstream_dependencies"] == {"load": [{"dag_id": "orders_etl",
                                                                                         "task_id": None}]}
