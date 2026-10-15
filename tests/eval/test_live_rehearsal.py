"""Live kit A4: the interactive rehearsal runner waits for all three scenarios and checks all three clears (no Docker
needed: the decisions are pure functions over what Airflow and the recording proxy reported)."""

import pytest

from demo.live_test import run_hero_live as live

RUN = "scheduled__2026-01-01T00:00:00+00:00"
READER, WRITER = "triage_reader", "triage_writer"


def ti(state, start="2026-10-16T10:00:00+00:00", end="2026-10-16T10:00:05+00:00", try_number=1, duration=5.0):
    return {"state": state, "try_number": try_number, "start_date": start, "end_date": end, "map_index": -1,
            "duration": duration}


def designed_runs() -> dict[str, dict]:
    """What Airflow shows when every scenario failed as designed."""
    return {
        live.DAG_ID: {"run_id": RUN, "state": "failed", "tis": {
            "extract": ti("success"), "load": ti("failed", end="2026-10-16T10:00:20+00:00"),
            "publish": ti("upstream_failed")}},
        live.DECLARED_DAG: {"run_id": RUN, "state": "failed", "tis": {
            "extract": ti("success"), "load": ti("failed", end="2026-10-16T10:00:40+00:00"),
            "publish": ti("upstream_failed")}},
        live.PROBE_DAG: {"run_id": RUN, "state": "success", "tis": {
            "wait_for_load_failure": ti("success"),
            "connectivity_probe": ti("success", start="2026-10-16T10:01:00+00:00")}},
        live.DOWNSTREAM_DAG: {"run_id": RUN, "state": "failed", "tis": {
            "wait_for_upstream": ti("failed", start="2026-10-16T10:00:45+00:00", end="2026-10-16T10:01:46+00:00",
                                    duration=61.0),
            "report": ti("upstream_failed")}},
        live.UPSTREAM_DAG: {"run_id": RUN, "state": "success", "tis": {
            "export": ti("success", start="2026-10-16T10:03:50+00:00", end="2026-10-16T10:03:55+00:00",
                         try_number=2)}},
    }


def failing(checks) -> list[str]:
    return [name for name, ok, _ in checks if not ok]


def test_all_three_scenarios_failed_as_designed():
    assert failing(live.scenario_checks(designed_runs())) == []


@pytest.mark.parametrize("dag,task,state", [
    (live.DAG_ID, "load", "success"),
    (live.DECLARED_DAG, "load", "success"),
    (live.DOWNSTREAM_DAG, "wait_for_upstream", "success"),
    (live.DOWNSTREAM_DAG, "report", "success"),
])
def test_a_scenario_that_did_not_fail_as_designed_is_reported(dag, task, state):
    runs = designed_runs()
    runs[dag]["tis"][task]["state"] = state
    assert failing(live.scenario_checks(runs))


def test_the_upstream_must_succeed_after_the_sensor_gave_up():
    """Otherwise the declared upstream is no evidence that the cause changed (A6's timing risk)."""
    runs = designed_runs()
    runs[live.UPSTREAM_DAG]["tis"]["export"]["end_date"] = "2026-10-16T10:01:30+00:00"  # before the sensor failed
    assert any("upstream succeeded after the sensor" in n for n in failing(live.scenario_checks(runs)))


def test_the_sensor_must_have_waited_its_full_timeout():
    runs = designed_runs()
    runs[live.DOWNSTREAM_DAG]["tis"]["wait_for_upstream"]["duration"] = 3.0
    assert any("waited" in n for n in failing(live.scenario_checks(runs)))


def test_the_probe_must_start_after_both_loads_failed():
    runs = designed_runs()
    runs[live.PROBE_DAG]["tis"]["connectivity_probe"]["start_date"] = "2026-10-16T10:00:30+00:00"  # before declared
    assert any("probe" in n for n in failing(live.scenario_checks(runs)))


# ----------------------------------------------------------------------------- after "done": the three clears


def clear(dag, tasks, *, dry_run=False, user=WRITER, status=200, run_id=RUN):
    body = {"dry_run": dry_run, "dag_run_id": run_id, "task_ids": list(tasks), "only_failed": True,
            "only_running": False, "include_upstream": False, "include_downstream": False, "include_future": False,
            "include_past": False, "reset_dag_runs": True}
    return {"method": "POST", "path": f"/api/v1/dags/{dag}/clearTaskInstances", "user": user, "status": status,
            "request": body}


def get(path="/api/v1/dags", user=READER):
    return {"method": "GET", "path": path, "user": user, "status": 200, "request": None}


RUN_IDS = {s.dag_id: RUN for s in live.SCENARIOS}


def before_after(changed: dict[str, list[str]]):
    before = {f"{dag}/{RUN}/{t}": ti("failed") for dag, tasks in
              {live.DAG_ID: ["extract", "load", "publish"], live.DECLARED_DAG: ["extract", "load", "publish"],
               live.DOWNSTREAM_DAG: ["wait_for_upstream", "report"], live.UPSTREAM_DAG: ["export"]}.items()
              for t in tasks}
    after = dict(before)
    for dag, tasks in changed.items():
        for t in tasks:
            after[f"{dag}/{RUN}/{t}"] = ti("success", try_number=2)
    return before, after


EXPECTED = {s.dag_id: list(s.cleared) for s in live.SCENARIOS}


def good_log():
    return [get(), clear(live.DAG_ID, ["load"], dry_run=True), clear(live.DAG_ID, ["load", "publish"]),
            get(), clear(live.DOWNSTREAM_DAG, ["wait_for_upstream", "report"]),
            clear(live.DECLARED_DAG, ["load", "publish"])]


def test_three_clears_one_per_scenario_and_nothing_else_passes():
    before, after = before_after(EXPECTED)
    assert failing(live.clear_checks(good_log(), before, after, RUN_IDS, READER, WRITER)) == []


def test_a_missing_scenario_clear_fails():
    before, after = before_after({k: v for k, v in EXPECTED.items() if k != live.DECLARED_DAG})
    log = good_log()[:-1]
    assert failing(live.clear_checks(log, before, after, RUN_IDS, READER, WRITER))


def test_a_second_clear_of_the_same_scenario_fails():
    before, after = before_after(EXPECTED)
    log = good_log() + [clear(live.DAG_ID, ["load", "publish"])]
    assert failing(live.clear_checks(log, before, after, RUN_IDS, READER, WRITER))


def test_a_clear_of_another_run_or_other_tasks_fails():
    before, after = before_after(EXPECTED)
    for bad in (clear(live.DAG_ID, ["load", "publish"], run_id="manual__x"), clear(live.DAG_ID, ["extract", "load"])):
        log = [e for e in good_log() if not (e["path"].endswith(f"/{live.DAG_ID}/clearTaskInstances")
                                              and not e["request"]["dry_run"])] + [bad]
        assert failing(live.clear_checks(log, before, after, RUN_IDS, READER, WRITER)), bad


def test_any_other_changed_task_instance_fails():
    before, after = before_after({**EXPECTED, live.UPSTREAM_DAG: ["export"]})
    assert failing(live.clear_checks(good_log(), before, after, RUN_IDS, READER, WRITER))


def test_the_read_user_may_only_get_and_the_write_user_only_clear():
    before, after = before_after(EXPECTED)
    assert failing(live.clear_checks(good_log() + [{**get(), "method": "PATCH"}], before, after, RUN_IDS, READER,
                                     WRITER))
    assert failing(live.clear_checks(good_log() + [get(user=WRITER)], before, after, RUN_IDS, READER, WRITER))


# ----------------------------------------------------------------------------- the presenter's steps and the agent


def test_steps_cover_setup_and_all_three_scenarios_with_the_airflow_web_address():
    text = live.interactive_steps_message(live.TARGETS["2.10.5"], "c", RUN_IDS)
    assert "Airflow web address http://127.0.0.1:8080" in text
    for dag in (live.DAG_ID, live.DECLARED_DAG, live.UPSTREAM_DAG, live.DOWNSTREAM_DAG):
        assert dag in text
    assert '{"wait_for_upstream": [{"dag_id": "triage_live_upstream"}]}' in text
    assert "Scenario 1" in text and "Scenario 2" in text and "Scenario 3" in text
    assert "Revoke" in text and "Declare" in text and "type done" in text


def test_only_the_rehearsal_agent_allows_three_healing_cycles(monkeypatch):
    """Scenario 3 diagnoses the declared run three times (BLOCKED, declared, revoked then declared again): the chain
    needs MAX_HEALING_CYCLES=3. The scripted hero keeps the default."""
    assert live.Agent("net", "LIVE", ("r", "p"), ("w", "p"), "v1", rehearsal=True).fixed_env()[
        "MAX_HEALING_CYCLES"] == "3"
    assert "MAX_HEALING_CYCLES" not in live.Agent("net", "LIVE", ("r", "p"), ("w", "p"), "v1").fixed_env()


def test_rehearsal_imports_answer_writes_nothing_only_for_the_sensor_dag():
    assert live.IMPORTS[live.DOWNSTREAM_DAG] == {t: live.WRITES_NOTHING for t in ("wait_for_upstream", "report")}
    for dag in (live.DAG_ID, live.DECLARED_DAG, live.UPSTREAM_DAG):
        assert all(a == live.UPSERT for a in live.IMPORTS[dag].values())
    assert live.DECLARED_UPSTREAM == {live.DOWNSTREAM_DAG: {"wait_for_upstream": [{"dag_id": live.UPSTREAM_DAG}]}}


# ----------------------------------------------------------------------------- A6: the scripted rehearsal


def test_scripted_rehearsal_supports_only_airflow_2_and_not_with_interactive(capsys):
    assert live.main(["--airflow", "3.3.2", "--rehearsal"]) == 2
    assert "Airflow 2.10.5" in capsys.readouterr().err
    assert live.main(["--airflow", "2.10.5", "--rehearsal", "--interactive"]) == 2
    assert "either" in capsys.readouterr().err


def test_scripted_rehearsal_reads_the_task_log_with_a_get_only():
    import inspect

    source = inspect.getsource(live.AirflowOps.task_log)
    assert "self.admin.get(" in source and ".post(" not in source


def test_scripted_rehearsal_runs_every_part_b_scenario_in_order():
    import inspect

    source = inspect.getsource(live.rehearsal_pass)
    assert source.index("r.setup()") < source.index("r.hero()") < source.index("r.sensor()") \
        < source.index("r.declared()") < source.index("clear_checks(")
