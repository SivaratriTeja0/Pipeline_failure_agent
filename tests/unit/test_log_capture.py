"""tests/log_capture.py sees what the logs really contain, where caplog does not (the leak tests rely on it)."""

import logging

from core.logging_setup import get_logger
from tests.log_capture import json_log_lines

MARK = "planted-log-marker-3c9e"


def test_a_value_in_an_extra_field_of_a_logger_made_during_the_test_is_captured(caplog):
    caplog.set_level(logging.DEBUG)
    with json_log_lines() as lines:
        log = get_logger("tests.unit.log_capture_made_late")  # created now: pytest attached nothing to it
        log.warning("something_happened", extra={"detail": MARK})
    assert any(MARK in line and '"msg": "something_happened"' in line for line in lines)
    assert MARK not in caplog.text  # the gap the helper closes: caplog.text has neither this logger nor extras


def test_a_record_of_a_propagating_logger_is_captured_with_its_fields():
    with json_log_lines() as lines:
        logging.getLogger("httpx").warning("third_party_line", extra={"where": MARK})
    assert any(MARK in line for line in lines)


def test_the_capture_ends_with_the_block():
    with json_log_lines() as lines:
        pass
    get_logger("tests.unit.log_capture_after").warning("after_the_block")
    assert lines == []
