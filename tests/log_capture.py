"""What the logs really contain, for tests that assert something never appears in a log.

pytest's ``caplog`` misses two things here. The project's loggers do not propagate (core/logging_setup.py), and pytest
attaches its capture handlers only to loggers that exist when a test starts, so a logger created during the test is
not captured. And ``caplog.text`` holds only each record's message, while the JSON log line also carries every
``extra`` field, which is where a value would most likely leak.

``json_log_lines`` records every line the project's JSON formatter produces, from any logger, whenever it was created,
exactly as it would be written (after the configured-secret redaction), plus every other record that reaches the root
logger, with all its fields.
"""

import logging
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

from core.logging_setup import JsonFormatter


class _Root(logging.Handler):
    def __init__(self, lines: list[str]) -> None:
        super().__init__(level=logging.DEBUG)
        self._lines = lines

    def emit(self, record: logging.LogRecord) -> None:
        self._lines.append(f"{record.name} {record.getMessage()} {record.__dict__}")


@contextmanager
def json_log_lines() -> Iterator[list[str]]:
    lines: list[str] = []
    original = JsonFormatter.format

    def recording(self: JsonFormatter, record: logging.LogRecord) -> str:
        out = original(self, record)
        lines.append(out)
        return out

    root = logging.getLogger()
    handler = _Root(lines)
    JsonFormatter.format = recording  # type: ignore[method-assign]
    root.addHandler(handler)
    try:
        yield lines
    finally:
        JsonFormatter.format = original  # type: ignore[method-assign]
        root.removeHandler(handler)


@pytest.fixture
def json_logs() -> Iterator[list[str]]:
    """The fixture form of json_log_lines: import it into a test module to use it by name."""
    with json_log_lines() as lines:
        yield lines
