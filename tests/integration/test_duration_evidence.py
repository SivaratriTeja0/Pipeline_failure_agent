"""Phase 2.5 (B-04): the duration of the failed attempt, compared with recent successful runs, is read (GET only) and
recorded as evidence, so a sensor that waited out its timeout is not read as a network failure.

The reading is a fact the investigator weighs (the MOCK investigator reads it as a capable model would); it never
decides rerun safety, the plan or approval.
"""

from core.evidence.conventions import DURATION_READING
from tests.integration.test_guided_fix import RUN, diagnose, guided_api, set_error

SENSOR_TIMEOUT = ("airflow.exceptions.AirflowSensorTimeout: Sensor has timed out; run duration of 3600.12 seconds "
                  "exceeds the specified timeout of 3600.0.")
EARLIER = ["scheduled__2026-10-03T00:00:00+00:00", "scheduled__2026-10-04T00:00:00+00:00",
           "scheduled__2026-10-05T00:00:00+00:00"]


def failed_load(api) -> dict:
    return next(t for t in api.state.task_instances if t["dag_run_id"] == RUN and t["task_id"] == "load")


def add_earlier_successes(api, durations: list[float]) -> None:
    template = failed_load(api)
    for run_id, seconds in zip(EARLIER, durations):
        day = run_id.split("__")[1]
        api.state.dag_runs.append({"dag_id": "sales_etl", "dag_run_id": run_id, "run_type": "scheduled",
                                   "logical_date": day, "start_date": day, "end_date": day, "state": "success",
                                   "external_trigger": False})
        api.state.task_instances.append({**template, "dag_run_id": run_id, "state": "success", "try_number": 1,
                                         "start_date": day, "end_date": day, "duration": seconds})


def duration_item(report: dict) -> dict:
    return next(e for e in report["evidence"] if e["metadata"].get(DURATION_READING))


def test_a_sensor_timeout_reads_as_late_upstream_data_not_a_network_failure():
    api, _ = guided_api()
    failed_load(api).update(operator="S3KeySensor", duration=3600.1)
    set_error(api, SENSOR_TIMEOUT)
    reads_before = len(api.state.request_log)
    incident_id = diagnose(api)
    report = api.get(f"/triage/{incident_id}").json()
    item = duration_item(report)
    assert item["metadata"][DURATION_READING] == "SENSOR_WAIT" and "S3KeySensor" in item["description"]
    assert report["failure_category"] == "UPSTREAM_DEPENDENCY" and report["failure_subcategory"] == "late_arrival"
    assert item["evidence_id"] in report["root_cause"]["evidence_ids"]
    assert all(r.method == "GET" for r in api.state.request_log[reads_before:])


def test_a_timeout_far_longer_than_usual_is_recorded_with_the_comparison():
    api, _ = guided_api()
    add_earlier_successes(api, [300.0, 310.0, 290.0])
    failed_load(api).update(duration=1800.0)
    set_error(api, "TimeoutError: the warehouse query timed out")
    report = api.get(f"/triage/{diagnose(api)}").json()
    item = duration_item(report)
    assert item["metadata"][DURATION_READING] == "LONGER_THAN_USUAL"
    # the three added runs plus the hero's own earlier success of load (200 s): median of 200, 290, 300, 310
    assert item["value"]["failed_seconds"] == 1800.0 and item["value"]["median_seconds"] == 295.0
    assert item["value"]["compared_runs"] == 4 and len(item["value"]["compared_run_ids"]) == 4
    assert "far longer than" in item["value"]["detail"]


def test_a_timeout_of_usual_length_on_a_normal_task_still_reads_as_network():
    api, _ = guided_api()
    add_earlier_successes(api, [90.0, 100.0, 95.0])
    set_error(api, "TimeoutError: the warehouse query timed out")
    report = api.get(f"/triage/{diagnose(api)}").json()
    assert duration_item(report)["metadata"][DURATION_READING] == "USUAL_LENGTH"
    assert report["failure_category"] == "NETWORK_CONNECTIVITY"


def test_the_hero_still_reads_as_a_network_failure_and_stays_automatable():
    api, _ = guided_api()
    report = api.get(f"/triage/{diagnose(api)}").json()
    assert report["failure_category"] == "NETWORK_CONNECTIVITY" and report["remediation_class"] == "AUTOMATABLE"
    assert duration_item(report)["metadata"][DURATION_READING] == "NO_HISTORY"  # only one earlier success of load
