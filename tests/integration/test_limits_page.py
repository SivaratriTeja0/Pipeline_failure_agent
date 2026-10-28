"""SPEC Part P (Limits page; GET /limits, any signed-in principal, read-only): every limit, timeout and lifetime in
effect, with a plain label, the value, what it limits, what happens beyond it and where it is counted. The entries
come from a fixed list in code; nothing shown is a secret, a credential, a reference, the credential-reference lists
or one of B4's always-refused names or prefixes."""

import json
import re

from core.models.enums import PrincipalType, Role
from security.credential_refs import SERVER_SETTINGS
from tests.api_helpers import build_api, pid
from tests.integration.test_servers_start import api_server, app_for  # noqa: F401 - api_server is a fixture

FIELDS = {"key", "label", "value", "limits", "beyond", "counted_in"}
REFUSED_PREFIXES = ("AIRFLOW_", "NOTIFY_", "LLM_", "ANTHROPIC_", "OPENAI_", "SECRETS_", "WEBHOOK_", "DATABASE_",
                    "AUTH_", "CREDENTIAL_", "DEMO_")
PLANTED = {"WEBHOOK_SECRET": "PLANTED-webhook-7a1c", "NOTIFY_SLACK_WEBHOOK_URL": "https://example.invalid/PLANTED-9d2",
           "UI_TEST_PLANTED_PASSWORD": "PLANTED-pw-33e0",
           "CREDENTIAL_ENV_READ_NAMES": "UI_TEST_PLANTED_PASSWORD"}


def limits(api, who="alice"):
    response = api.get("/limits", who=who)
    assert response.status_code == 200, response.text
    return response.json()["limits"]


def test_limits_lists_every_limit_with_value_and_effect():
    api = build_api(env={"MAX_TASKS_CLEARED": "7", "APPROVAL_TTL_MINUTES": "45", "CONNECT_CHECKS_PER_HOUR": "33",
                         "LOGIN_ATTEMPTS_PER_MINUTE": "9"})
    rows = limits(api, who=pid(PrincipalType.HUMAN, Role.VIEWER))
    assert rows and all(set(r) == FIELDS and all(str(r[f]).strip() for f in FIELDS) for r in rows)
    by_key = {r["key"]: r for r in rows}
    assert len(by_key) == len(rows)  # one row per limit
    assert by_key["tasks_per_plan"]["value"] == "7"
    assert by_key["approval_lifetime"]["value"] == "45 minutes" and "BLOCKED" in by_key["approval_lifetime"]["beyond"]
    assert by_key["read_checks_per_server"]["value"] == "33 per hour" and "429" in by_key["read_checks_per_server"]["beyond"]
    assert by_key["sign_ins_per_client"]["value"] == "9 per minute"
    assert by_key["healing_cycles"]["beyond"].startswith("ESCALATED")
    assert {"API process memory", "the database"} <= {r["counted_in"] for r in rows}
    for key in ("healing_cycles", "failed_sign_ins", "approval_lifetime", "high_risk_approvals", "tasks_per_plan", "actions_per_dag",
                "verification", "reconcile", "sign_ins_per_client", "password_lockout", "session_lifetime",
                "write_checks", "write_check_validity", "healing_setup_requests", "read_check_timeouts",
                "read_checks_per_person", "connection_tests", "read_checks_per_host", "read_checks_per_server",
                "failed_runs_list", "idempotency_declaration", "check_declaration", "investigation_calls",
                "log_and_evidence_size"):
        assert key in by_key, key


def test_limits_contains_no_secret_or_refused_name():
    api = build_api(env=PLANTED)
    text = json.dumps(limits(api))
    for value in PLANTED.values():
        assert value not in text
    for name in SERVER_SETTINGS | set(PLANTED):
        assert not re.search(rf"\b{re.escape(name)}\b", text), name
    for prefix in REFUSED_PREFIXES:
        assert prefix not in text, prefix
    assert "env:" not in text and "fingerprint" not in text.lower()


def test_limits_is_read_only():
    api = build_api()
    assert api.client.get("/limits").status_code == 401
    before = len(api.container.audit_store.all())
    for who in ("alice", pid(PrincipalType.SERVICE, Role.VIEWER)):
        limits(api, who=who)
    for method in ("POST", "PUT", "PATCH", "DELETE"):
        assert api.client.request(method, "/limits", headers=api.h("human-admin"),
                                  json={"value": 1}).status_code == 405
    assert len(api.container.audit_store.all()) == before


def test_the_limits_page_shows_the_table(api_server):
    url, _ = api_server
    at = app_for(url, "Limits")
    assert at.dataframe, "the limits table"
    assert any("changes nothing" in c.value for c in at.caption)

