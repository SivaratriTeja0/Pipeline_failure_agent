"""Phase 2.5 (B-04): the failed attempt's duration, compared with recent successful runs of the same task.

A deterministic reading of facts read from Airflow, recorded as evidence: it never decides a category, rerun safety
or a plan. It lets the investigator tell a sensor that waited out its timeout (something upstream did not arrive)
from a network timeout.
"""

import pytest

from core.evidence.duration import DurationReading, read_duration


def test_a_sensor_that_timed_out_was_waiting_for_something_upstream():
    r = read_duration(failed_seconds=3600.4, operator="S3KeySensor", recent_seconds=[120, 130, 125])
    assert r.reading is DurationReading.SENSOR_WAIT
    assert "S3KeySensor" in r.detail and "1h 0m" in r.detail


@pytest.mark.parametrize("operator", ["ExternalTaskSensor", "airflow.sensors.filesystem.FileSensor", "SqlSensor"])
def test_any_sensor_operator_is_recognised(operator):
    assert read_duration(failed_seconds=600, operator=operator, recent_seconds=[]).reading is DurationReading.SENSOR_WAIT


def test_a_run_far_longer_than_usual():
    r = read_duration(failed_seconds=1800, operator="PythonOperator", recent_seconds=[300, 310, 290, 305])
    assert r.reading is DurationReading.LONGER_THAN_USUAL
    assert r.median_seconds == pytest.approx(302.5) and r.ratio == pytest.approx(1800 / 302.5)
    assert "4 recent successful runs" in r.detail


def test_a_run_of_its_usual_length():
    r = read_duration(failed_seconds=320, operator="PythonOperator", recent_seconds=[300, 310, 290])
    assert r.reading is DurationReading.USUAL_LENGTH


def test_double_the_median_but_under_a_minute_longer_is_still_usual():
    r = read_duration(failed_seconds=40, operator="PythonOperator", recent_seconds=[18, 20, 22])
    assert r.reading is DurationReading.USUAL_LENGTH


@pytest.mark.parametrize("recent", [[], [300], [300, 310]])
def test_fewer_than_three_successful_runs_is_no_history(recent):
    r = read_duration(failed_seconds=1800, operator="PythonOperator", recent_seconds=recent)
    assert r.reading is DurationReading.NO_HISTORY and str(len(recent)) in r.detail


def test_an_unreadable_duration_is_said_so_and_never_guessed():
    r = read_duration(failed_seconds=None, operator="S3KeySensor", recent_seconds=[100, 100, 100])
    assert r.reading is DurationReading.UNREADABLE


def test_the_same_facts_always_give_the_same_reading():
    args = {"failed_seconds": 1800.0, "operator": "PythonOperator", "recent_seconds": [300.0, 310.0, 290.0]}
    assert read_duration(**args) == read_duration(**args)
