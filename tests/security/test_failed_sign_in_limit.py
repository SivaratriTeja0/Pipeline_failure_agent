"""SPEC Part M: FAILED_SIGN_INS_PER_MINUTE (default 300) counts failed sign-ins only, from every client together;
beyond it sign-ins are refused with 429 until the minute has passed, and when it trips the server logs a security
warning and writes SIGN_IN_FLOOD (count and window only). It and the per-account lock read no forwarded value. It is
a brake on guessing at scale, not a protection for availability, and the Limits page says so."""

from fastapi.testclient import TestClient

from core.config import Settings
from core.models.enums import AuditEventType
from tests.api_helpers import build_api
from tests.log_capture import json_logs  # noqa: F401 - a fixture, used by name

UI = "10.0.5.10"
ENV = {"FAILED_SIGN_INS_PER_MINUTE": "5", "LOGIN_ATTEMPTS_PER_MINUTE": "1000",  # isolate the server-wide limit
       "TRUSTED_UI_SERVERS": UI}


def attempt(client, principal_id, password="wrong-test-only-pw", forwarded=None) -> int:
    headers = {} if forwarded is None else {"X-Forwarded-For": forwarded}
    return client.post("/auth/login", headers=headers,
                       json={"principal_id": principal_id, "password": password}).status_code


def floods(api):
    return [e for e in api.container.audit_store.all() if e.event_type is AuditEventType.SIGN_IN_FLOOD]


def test_the_default_is_300():
    assert Settings.from_env({}).failed_sign_ins_per_minute == 300


def test_server_wide_limit_counts_failures_only_warns_and_audits_when_it_trips(json_logs):
    api = build_api(env=ENV)
    api.container.login.set_password("carol", "carol-test-only-passphrase")
    for _ in range(8):  # successes never count
        assert attempt(api.client, "carol", "carol-test-only-passphrase") == 200
    codes = [attempt(api.client, f"nobody-{i}") for i in range(5)]
    assert codes == [401] * 5
    assert attempt(api.client, "nobody-x") == 429  # the 6th sign-in: refused for everyone
    assert attempt(api.client, "carol", "carol-test-only-passphrase") == 429  # a right password too
    [flood] = floods(api)  # written once, when it tripped
    assert flood.payload == {"failed_sign_ins": 5, "window_seconds": 60}
    assert any("sign_in_flood" in line for line in json_logs)
    api.clock.advance(61)  # the minute has passed
    assert attempt(api.client, "carol", "carol-test-only-passphrase") == 200
    assert len(floods(api)) == 1


def test_the_account_lock_and_server_wide_failed_sign_in_limit_ignore_forwarded_values():
    api = build_api(env=ENV)
    ui = TestClient(api.client.app, client=(UI, 50000))
    codes = [attempt(ui, f"nobody-{i}", forwarded=f"198.51.100.{i}") for i in range(6)]
    assert codes == [401] * 5 + [429]  # five different browsers, one server-wide count
    api = build_api(env={**ENV, "FAILED_SIGN_INS_PER_MINUTE": "1000"})
    api.container.login.set_password("carol", "carol-test-only-passphrase")
    ui = TestClient(api.client.app, client=(UI, 50000))
    for i in range(5):  # five wrong passwords from five different browsers lock the one account
        assert attempt(ui, "carol", forwarded=f"198.51.100.{i}") in (401, 429)
    assert attempt(ui, "carol", "carol-test-only-passphrase", forwarded="198.51.100.200") == 429  # locked


def test_the_limits_page_shows_it_as_a_brake_not_availability():
    api = build_api(env={"FAILED_SIGN_INS_PER_MINUTE": "300"})
    row = next(r for r in api.get("/limits").json()["limits"] if r["key"] == "failed_sign_ins")
    assert row["value"] == "300 per minute" and row["counted_in"] == "API process memory"
    assert "429" in row["beyond"] and "brake on guessing at scale, not a protection for availability" in row["beyond"]
