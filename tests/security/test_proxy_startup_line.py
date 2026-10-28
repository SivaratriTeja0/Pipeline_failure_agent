"""SPEC Part M (startup line and warning): at startup the API and the UI each print the entries of both lists in
effect, or "none (X-Forwarded-For is ignored)". When both lists are empty and a request arrives carrying
X-Forwarded-For, the server logs one warning per process; the header is still ignored."""

import sys
from pathlib import Path

from tests.api_helpers import build_api
from tests.log_capture import json_logs  # noqa: F401 - a fixture, used by name

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
import forwarding  # noqa: E402

WARNING = ("X-Forwarded-For received but TRUSTED_PROXIES and TRUSTED_UI_SERVERS are empty: if a reverse proxy or the "
           "agent's UI is in front, list it")


def lines_with(lines, text):
    return [line for line in lines if text in line]


def test_startup_prints_both_lists_and_warns_once_when_empty_behind_a_proxy(json_logs):
    build_api(env={"TRUSTED_PROXIES": "10.0.9.0/24", "TRUSTED_UI_SERVERS": "10.0.5.10"})
    [line] = lines_with(json_logs, "proxy_lists_in_effect")
    assert "10.0.9.0/24" in line and "10.0.5.10/32" in line
    json_logs.clear()

    api = build_api(env={})
    [line] = lines_with(json_logs, "proxy_lists_in_effect")
    assert line.count("none (X-Forwarded-For is ignored)") == 2
    assert not lines_with(json_logs, WARNING)
    for i in range(3):  # several requests carrying the header: one warning per process
        api.client.get("/health", headers={"X-Forwarded-For": f"198.51.100.{i}"})
        api.client.post("/auth/login", headers={"X-Forwarded-For": "198.51.100.9"},
                        json={"principal_id": "nobody", "password": "wrong-test-only-pw"})
    assert len(lines_with(json_logs, WARNING)) == 1
    assert "198.51.100" not in "\n".join(lines_with(json_logs, "forwarded_for_without_trusted_lists"))  # no value


def test_no_warning_when_a_list_is_set():
    import io
    import logging

    for env in ({"TRUSTED_PROXIES": "10.0.9.0/24"}, {"TRUSTED_UI_SERVERS": "10.0.5.10"}):
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        logging.getLogger().addHandler(handler)
        try:
            api = build_api(env=env)
            api.client.get("/health", headers={"X-Forwarded-For": "198.51.100.1"})
        finally:
            logging.getLogger().removeHandler(handler)
        assert WARNING not in stream.getvalue()


def test_the_ui_prints_its_line_once_and_warns_once():
    forwarding.reset_notices()
    assert forwarding.startup_line("10.0.9.0/24", "") == (
        "TRUSTED_PROXIES: 10.0.9.0/24; TRUSTED_UI_SERVERS: none (X-Forwarded-For is ignored)")
    assert forwarding.startup_line("10.0.9.0/24", "") is None  # once per process
    forwarding.reset_notices()
    assert forwarding.unlisted_forwarding_warning("", "", forwarded_present=False) is None
    assert forwarding.unlisted_forwarding_warning("", "", forwarded_present=True) == WARNING
    assert forwarding.unlisted_forwarding_warning("", "", forwarded_present=True) is None  # once
    forwarding.reset_notices()
    assert forwarding.unlisted_forwarding_warning("10.0.9.0/24", "", forwarded_present=True) is None
