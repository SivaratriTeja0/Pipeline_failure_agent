"""SPEC A8, B4, B5, C10, L6-L8, I26: in LIVE, healing runs only through a connection's own write access, saved by a
HUMAN ADMIN of the customer and verified for the credentials as they are now.

- startup: LIVE needs a valid SECRETS_ENCRYPTION_KEY and refuses any AIRFLOW_WRITE_* variable;
- "verified" is bound to the credential version, a keyed fingerprint of the resolved values, LIVE mode and an age
  below WRITE_CHECK_MAX_AGE_HOURS; checks are rate-limited per connection and every attempt is audited;
- approval records the connection, credential version and fingerprint from the server; approval is refused, and
  policy, the live re-check and the pre-dispatch check BLOCK, whenever the credentials no longer match;
- replacing or removing credentials gives a new version and blocks every unexecuted plan of the connection;
- a 401 or 403 on the pre-flight dry-run blocks and returns the connection to "not verified";
- a pipeline without a connection has no executor in LIVE; no credential, resolved value or fingerprint ever leaves.

Every refusal is checked against FAKE AIRFLOW (DEMO)'s request log: nothing mutating is ever sent.
"""

import base64
import json
import logging
from datetime import timedelta

import httpx
import pytest

from actions.write_access import CredentialBinding, WriteCheckRecord, write_access_status
from core.config import ConfigurationError, ExecutionMode, Settings, validate_startup
from core.models.enums import ApprovalDecision, AuditEventType, ExecutionStatus, IncidentState
from security.credential_refs import ReferencePolicy
from security.secret_store import DOCUMENTED_EXAMPLE_KEYS, SecretStore, SecretStoreError
from tests.api_helpers import build_api
from tests.integration.test_guided_fix import GUIDED_READER, GUIDED_WRITER, KEY, card_of, diagnose, guided_api
from tests.log_capture import json_logs  # noqa: F401 - a fixture, used by name

WRITER = GUIDED_WRITER  # what guided_api saved as write access
NEW_WRITER = {"username": "ravi-writer-2", "password": "writer-password-example-2"}
NEW_READER = {"username": "ravi-reader-2", "password": "reader-password-example-2"}
# env: references for write access (SPEC B4: listed for write only); placeholder values for the fake Airflow
REF_ENV = {"CREDENTIAL_ENV_WRITE_NAMES": "RAVI_WRITE_*", "RAVI_WRITE_USERNAME": "ravi-writer-env",
           "RAVI_WRITE_PASSWORD": "writer-env-example"}
REF = {"username": "env:RAVI_WRITE_USERNAME", "password": "env:RAVI_WRITE_PASSWORD"}


# ---------------------------------------------------------------- helpers


def mutating(api) -> list:
    return [r for r in api.state.request_log if r.method not in ("GET", "HEAD", "OPTIONS")]


def clears(api) -> list:
    return [r for r in mutating(api) if r.path.endswith("/clearTaskInstances") and r.body.get("dry_run") is False]


def view(api, cid) -> dict:
    return next(v for v in api.get("/airflow-connections").json() if v["connection_id"] == cid)


def put_write(api, cid, creds, who="human-admin"):
    return api.client.put(f"/airflow-connections/{cid}/write-credentials", headers=api.h(who),
                          json={"username": None, "password": None, "token": None, **creds})


def put_read(api, cid, creds, who="human-engineer", **extra):
    return api.client.put(f"/airflow-connections/{cid}/read-credentials", headers=api.h(who),
                          json={"username": None, "password": None, "token": None, **creds, **extra})


def delete_write(api, cid, who="human-admin"):
    return api.client.delete(f"/airflow-connections/{cid}/write-credentials", headers=api.h(who))


def test_write(api, cid, who="human-admin"):
    return api.post(f"/airflow-connections/{cid}/test-write", who=who)


test_write.__test__ = False  # a helper, not a test


def pending(api, incident_id: str) -> tuple[str, dict]:
    solution = card_of(api, incident_id)
    plan_view = solution["plan"]
    plan = plan_view["plan"]
    body = {"plan_version": plan["plan_version"], "displayed_plan_hash": plan_view["server_plan_hash"],
            "conditions_acknowledged": [c["condition_id"] for c in plan["conditions"]]}
    return plan["remediation_id"], body


def orchestrator(api, incident_id: str):
    return api.container.orchestrator_for_incident(incident_id)


def approve_only(api, incident_id: str, who: str = "alice", **extra):
    """Record a complete approval without executing it, so a test can change the world before execution."""
    rid, body = pending(api, incident_id)
    principal = api.container.auth.lookup(who)
    outcome = orchestrator(api, incident_id).approve(rid, principal, {**body, **extra}, execute=False)
    assert outcome.approval is not None and outcome.approval.complete
    return rid


def execute(api, incident_id: str, rid: str):
    return orchestrator(api, incident_id).execute(rid)


def plan_of(api, rid: str):
    return api.container.store.get_plan(rid)


def events(api, key: str, kind: AuditEventType) -> list:
    return [e for e in api.container.audit_store.for_incident(key) if e.event_type is kind]


def fingerprint_of(api, creds: dict) -> str:
    values = {"username": None, "password": None, "token": None, **creds}
    return api.container.connections.secrets.fingerprint(values)


class Recording(httpx.BaseTransport):
    """Passes requests to FAKE AIRFLOW (DEMO), keeping each request's Authorization header; can refuse writes."""

    def __init__(self, inner: httpx.BaseTransport, *, write_status: int | None = None,
                 read_error: Exception | None = None) -> None:
        self.inner, self.write_status, self.read_error = inner, write_status, read_error
        self.auth: list[tuple[str, str, str]] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.auth.append((request.method, request.url.path, request.headers.get("authorization", "")))
        if request.method == "GET" and self.read_error is not None:
            raise self.read_error
        if request.method == "POST" and self.write_status is not None:
            return httpx.Response(self.write_status, json={"title": "refused"})
        return self.inner.handle_request(request)


def through(api, cid, **kw) -> Recording:
    """Route the connection's clients (rebuilt on next use) through a Recording transport."""
    manager = api.container.connections
    original = api.container.fake_read_http._transport
    recording = Recording(original, **kw)
    manager._transport = recording
    manager._runtimes.pop(cid, None)
    return recording


def basic_user(header: str) -> str:
    return base64.b64decode(header.removeprefix("Basic ")).decode().split(":", 1)[0]


# ---------------------------------------------------------------- startup


LIVE_ENV = {"HEALING_ENABLED": "true", "HEALING_EXECUTION_MODE": "LIVE", "DEMO_MODE": "false",
            "AUTH_PROVIDER": "token", "SECRETS_ENCRYPTION_KEY": KEY}


def test_I26_live_starts_with_a_valid_key_and_no_operator_write_credentials():
    validate_startup(Settings.from_env(LIVE_ENV))


@pytest.mark.parametrize("name", ["AIRFLOW_WRITE_USERNAME", "AIRFLOW_WRITE_PASSWORD", "AIRFLOW_WRITE_TOKEN"])
def test_I26_live_is_refused_when_any_airflow_write_variable_is_set(name):
    with pytest.raises(ConfigurationError, match="AIRFLOW_WRITE_"):
        validate_startup(Settings.from_env({**LIVE_ENV, name: "placeholder"}))


@pytest.mark.parametrize("key, reason", [(None, "SECRETS_ENCRYPTION_KEY"), ("not-a-fernet-key", "SECRETS_ENCRYPTION_KEY"),
                                         (next(iter(DOCUMENTED_EXAMPLE_KEYS)), "SECRETS_ENCRYPTION_KEY")])
def test_I26_live_requires_a_valid_secrets_encryption_key(key, reason):
    env = {k: v for k, v in LIVE_ENV.items() if k != "SECRETS_ENCRYPTION_KEY"}
    if key is not None:
        env["SECRETS_ENCRYPTION_KEY"] = key
    with pytest.raises(ConfigurationError, match=reason):
        validate_startup(Settings.from_env(env))


def test_dry_run_still_starts_with_operator_write_credentials_and_no_key():
    validate_startup(Settings.from_env({"AIRFLOW_WRITE_USERNAME": "w", "AIRFLOW_WRITE_PASSWORD": "p"}))


def test_I26_a_pipeline_without_a_connection_has_no_executor_in_live():
    api = build_api(live=True, env={"AIRFLOW_READ_USERNAME": "reader", "AIRFLOW_READ_PASSWORD": "pw-example"})
    assert api.container.backends.get("airflow") is None
    assert api.container.orchestrators["airflow"].action_capabilities == frozenset()


# ---------------------------------------------------------------- the fingerprint


def test_the_fingerprint_is_keyed_deterministic_and_covers_every_field():
    store = SecretStore(KEY, {})
    values = {"username": "u", "password": "p", "token": None}
    fp = store.fingerprint(values)
    assert len(fp) == 64 and fp == store.fingerprint(dict(values))
    assert SecretStore(SecretStore.generate_key(), {}).fingerprint(values) != fp  # keyed
    for field, other in (("username", "u2"), ("password", "p2"), ("token", "t")):
        assert store.fingerprint({**values, field: other}) != fp
    with pytest.raises(SecretStoreError):
        SecretStore(None, {}).fingerprint(values)  # never without the key


# ---------------------------------------------------------------- "verified" is bound to four things


def _record(**overrides) -> WriteCheckRecord:
    from datetime import datetime, timezone

    base = {"status": "verified", "detail": "ok", "credential_version": 3, "fingerprint": "a" * 64,
            "mode": "LIVE", "checked_at": datetime(2026, 10, 22, 12, tzinfo=timezone.utc)}
    return WriteCheckRecord.model_validate({**base, **overrides})


@pytest.mark.parametrize("record, version, fingerprint, mode, age_s, verified, reason", [
    ({}, 3, "a" * 64, ExecutionMode.LIVE, 0, True, ""),
    ({}, 4, "a" * 64, ExecutionMode.LIVE, 0, False, "credentials changed"),
    ({}, 3, "b" * 64, ExecutionMode.LIVE, 0, False, "value changed"),
    ({"mode": "DRY_RUN"}, 3, "a" * 64, ExecutionMode.LIVE, 0, False, "DRY_RUN"),
    ({}, 3, "a" * 64, ExecutionMode.DRY_RUN, 0, False, "DRY_RUN"),
    ({}, 3, "a" * 64, ExecutionMode.LIVE, 24 * 3600 - 1, True, ""),
    ({}, 3, "a" * 64, ExecutionMode.LIVE, 24 * 3600, False, "WRITE_CHECK_MAX_AGE_HOURS"),
    ({}, 3, "a" * 64, ExecutionMode.LIVE, 24 * 3600 + 1, False, "WRITE_CHECK_MAX_AGE_HOURS"),
    ({"status": "not_verified", "detail": "no DAG run to preview"}, 3, "a" * 64, ExecutionMode.LIVE, 0, False,
     "no DAG run"),
])
def test_I26_verified_is_bound_to_version_fingerprint_live_mode_and_age(record, version, fingerprint, mode, age_s,
                                                                          verified, reason):
    rec = _record(**record)
    status, detail = write_access_status(rec, credential_version=version, fingerprint=fingerprint, mode=mode,
                                         now=rec.checked_at + timedelta(seconds=age_s), max_age_hours=24)
    assert (status == "verified") is verified
    assert reason in detail
    assert "a" * 64 not in detail and "b" * 64 not in detail  # the fingerprint is never shown


def test_I26_no_check_at_all_is_not_verified():
    from datetime import datetime, timezone

    status, detail = write_access_status(None, credential_version=1, fingerprint="a" * 64, mode=ExecutionMode.LIVE,
                                         now=datetime(2026, 10, 22, tzinfo=timezone.utc), max_age_hours=24)
    assert status == "not_verified" and "Test write access" in detail


def test_I26_the_api_shows_verified_until_the_maximum_age_and_then_refuses_approval():
    api, cid = guided_api()
    assert view(api, cid)["write_access"] == "verified"
    incident_id = diagnose(api)
    api.clock.advance(24 * 3600 - 1)
    assert view(api, cid)["write_access"] == "verified"
    api.clock.advance(1)
    shown = view(api, cid)
    assert shown["write_access"] == "not_verified" and "WRITE_CHECK_MAX_AGE_HOURS" in shown["write_access_detail"]
    rid, body = pending(api, incident_id)
    refused = api.post(f"/remediation/{rid}/approve", json=body)
    assert refused.status_code == 409, refused.text
    assert "write access not verified for the current credentials: use Test write access" in refused.json()["detail"]
    assert api.container.store.approvals_for(rid) == [] and clears(api) == []


# ---------------------------------------------------------------- the write-access check


def test_I26_write_checks_are_rate_limited_per_connection_and_every_attempt_is_audited():
    api, cid = guided_api()  # one check at save (nothing to preview yet), one after the import
    assert len(events(api, f"connection:{cid}", AuditEventType.WRITE_ACCESS_CHECKED)) == 2
    for _ in range(4):
        assert test_write(api, cid).status_code == 200
    sent = len(mutating(api))
    refused = test_write(api, cid)
    assert refused.status_code == 429 and "WRITE_CHECKS_PER_HOUR" in refused.text
    assert len(mutating(api)) == sent  # nothing was sent
    checked = events(api, f"connection:{cid}", AuditEventType.WRITE_ACCESS_CHECKED)
    assert len(checked) == 7 and checked[-1].payload["result"] == "refused_rate_limited"
    for event in checked:
        payload = event.payload
        assert payload["connection_id"] == cid and payload["by"] == "human-admin"
        assert isinstance(payload["credential_version"], int) and payload["result"]
        text = json.dumps(payload)
        assert WRITER["password"] not in text and WRITER["username"] not in text
        assert fingerprint_of(api, WRITER) not in text
    api.clock.advance(3600)
    assert test_write(api, cid).status_code == 200  # the window moved on


def test_I26_the_check_sends_exactly_one_dry_run_request_as_the_write_user_and_nothing_else():
    api, cid = guided_api()
    recording = through(api, cid)
    before = len(mutating(api))
    assert test_write(api, cid).json()["status"] == "verified"
    sent = mutating(api)[before:]
    assert len(sent) == 1 and sent[0].path.endswith("/clearTaskInstances") and sent[0].body["dry_run"] is True
    posts = [a for a in recording.auth if a[0] == "POST"]
    assert len(posts) == 1 and basic_user(posts[0][2]) == WRITER["username"]  # as the write user
    assert all(basic_user(a[2]) != WRITER["username"] for a in recording.auth if a[0] == "GET")


# ---------------------------------------------------------------- the approval binds the credentials


def test_I26_a_live_approval_records_the_connection_version_and_fingerprint_from_the_server():
    api, cid = guided_api()
    incident_id = diagnose(api)
    rid, body = pending(api, incident_id)
    forged = {"connection_id": "conn-000000000000", "credential_version": 99, "credential_fingerprint": "0" * 64}
    accepted = api.post(f"/remediation/{rid}/approve", json={**body, **forged})
    assert accepted.status_code == 200 and accepted.json()["complete"] is True, accepted.text
    record = next(a for a in api.container.store.approvals_for(rid) if a.decision is ApprovalDecision.APPROVED)
    assert record.connection_id == cid and record.credential_version == view(api, cid)["credential_version"]
    assert record.credential_fingerprint == fingerprint_of(api, WRITER)
    suspicious = events(api, incident_id, AuditEventType.SUSPICIOUS_REQUEST)
    assert suspicious and set(forged) <= set(suspicious[-1].payload["fields"])
    granted = events(api, incident_id, AuditEventType.APPROVAL_GRANTED)[-1].payload
    assert granted["connection_id"] == cid and granted["credential_version"] == record.credential_version
    dispatched = events(api, incident_id, AuditEventType.EXECUTION_DISPATCHED)[-1].payload
    assert dispatched["connection_id"] == cid and dispatched["credential_version"] == record.credential_version
    assert len(clears(api)) == 1
    shown = api.get(f"/remediation/{rid}").json()
    assert all("credential_fingerprint" not in a for a in shown["approval_records"])
    assert record.credential_fingerprint not in json.dumps(shown)


def _unset_write_reference(api, cid):
    api.container.env.pop("RAVI_WRITE_PASSWORD")


def _delist_write_reference(api, cid):  # as after a restart with RAVI_WRITE_* removed from the list
    secrets = api.container.connections.secrets
    secrets._policy = ReferencePolicy.from_env({}, demo_mode=False)


def _wrong_key(api, cid):  # as after a restart with another SECRETS_ENCRYPTION_KEY
    manager = api.container.connections
    manager.secrets = SecretStore(SecretStore.generate_key(), api.container.env, api.container.credential_refs)


def _expire_check(api, cid):  # the last check is WRITE_CHECK_MAX_AGE_HOURS old (the approval itself is not)
    repo = api.container.connections.repo
    state = repo.credential_state(cid)
    old = state.write_check.model_copy(update={"checked_at": state.write_check.checked_at - timedelta(hours=24)})
    assert repo.set_write_check(cid, state.credential_version, old)


def _other_connection(api, cid):
    reg = api.container.repo.get_pipeline("sales_etl")
    api.container.repo.save_pipeline(reg.model_copy(update={"connection_id": "conn-0000000000ff"}), "test")


def _unreachable(api, cid):
    through(api, cid, read_error=httpx.ConnectError("refused"))


REFUSALS = [  # (name, change, reason, write access saved as env: references)
    ("not verified", _expire_check, "write access not verified for the current credentials: use Test write access",
     True),
    ("reference not set", _unset_write_reference, "RAVI_WRITE_PASSWORD", True),
    ("reference de-listed", _delist_write_reference, "RAVI_WRITE_", True),
    ("undecryptable", _wrong_key, "cannot decrypt", False),  # typed, encrypted write credentials
    ("another connection", _other_connection, "another connection", True),
    ("unreachable", _unreachable, "unreachable", True),
]


def _with_reference(api, cid):
    """Write access saved as env: references (SPEC B4) and verified."""
    assert put_write(api, cid, REF).status_code == 200
    assert test_write(api, cid).json()["status"] == "verified"


def _set_up(refs: bool):
    api, cid = guided_api(env=REF_ENV)
    if refs:
        _with_reference(api, cid)
    return api, cid


@pytest.mark.parametrize("name, change, reason, refs", REFUSALS, ids=[r[0] for r in REFUSALS])
def test_I26_approval_is_refused_and_nothing_is_recorded_or_sent(name, change, reason, refs):
    api, cid = _set_up(refs)
    incident_id = diagnose(api)
    rid, body = pending(api, incident_id)
    before = len(mutating(api))
    change(api, cid)
    refused = api.post(f"/remediation/{rid}/approve", json=body)
    assert refused.status_code == 409, refused.text
    assert reason in refused.json()["detail"]
    assert api.container.store.approvals_for(rid) == []
    assert not events(api, incident_id, AuditEventType.APPROVAL_GRANTED)
    assert mutating(api)[before:] == [] and clears(api) == []
    for secret in (REF_ENV["RAVI_WRITE_PASSWORD"], WRITER["password"]):
        assert secret not in refused.text


@pytest.mark.parametrize("name, change, reason, refs", REFUSALS, ids=[r[0] for r in REFUSALS])
def test_I26_policy_blocks_when_the_credentials_no_longer_hold_after_approval(name, change, reason, refs):
    api, cid = _set_up(refs)
    incident_id = diagnose(api)
    rid = approve_only(api, incident_id)
    before = len(mutating(api))
    change(api, cid)
    execute(api, incident_id, rid)
    plan = plan_of(api, rid)
    assert plan.execution_status is ExecutionStatus.BLOCKED and reason in plan.block_reason
    assert events(api, incident_id, AuditEventType.POLICY_BLOCKED)
    assert mutating(api)[before:] == [] and clears(api) == []


def test_I26_repointing_a_reference_after_approval_blocks_with_credential_value_changed():
    api, cid = guided_api(env=REF_ENV)
    _with_reference(api, cid)
    incident_id = diagnose(api)
    rid = approve_only(api, incident_id)
    before = len(mutating(api))
    api.container.env["RAVI_WRITE_PASSWORD"] = "another-writer-example"
    execute(api, incident_id, rid)
    plan = plan_of(api, rid)
    assert plan.execution_status is ExecutionStatus.BLOCKED and "credential value changed" in plan.block_reason
    assert mutating(api)[before:] == []
    assert "another-writer-example" not in json.dumps([e.payload for e in api.container.audit_store.all()])


def test_I26_the_live_recheck_resolves_and_fingerprints_the_credentials_again():
    api, cid = guided_api(env=REF_ENV)
    _with_reference(api, cid)
    incident_id = diagnose(api)
    rid = approve_only(api, incident_id)
    executor = orchestrator(api, incident_id)._executor
    original = executor._policy.registration_checks

    calls = []

    def repoint_between_policy_and_the_live_recheck(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:  # the first call is inside policy validation; the second starts the live re-check
            api.container.env["RAVI_WRITE_PASSWORD"] = "another-writer-example"
        return original(*args, **kwargs)

    executor._policy.registration_checks = repoint_between_policy_and_the_live_recheck
    before = len(mutating(api))
    execute(api, incident_id, rid)
    plan = plan_of(api, rid)
    assert plan.execution_status is ExecutionStatus.BLOCKED and "credential value changed" in plan.block_reason
    assert events(api, incident_id, AuditEventType.POLICY_VALIDATED)
    assert events(api, incident_id, AuditEventType.REVALIDATION_BLOCKED)
    assert mutating(api)[before:] == []


def test_I26_credentials_replaced_after_the_live_recheck_are_caught_before_dispatch_and_never_retried():
    api, cid = guided_api()
    incident_id = diagnose(api)
    rid = approve_only(api, incident_id)
    store = api.container.store
    original = store.write_ahead
    admin = api.container.auth.lookup("human-admin")

    def replace_after_the_write_ahead(*args, **kwargs):
        queued = original(*args, **kwargs)
        api.container.connections.set_write_credentials(cid, {"token": None, **NEW_WRITER}, admin)
        return queued

    store.write_ahead = replace_after_the_write_ahead
    before = len(mutating(api))
    execute(api, incident_id, rid)
    store.write_ahead = original
    plan = plan_of(api, rid)
    assert plan.execution_status is ExecutionStatus.BLOCKED and plan.action_execution_id is not None
    assert "Airflow credentials changed" in plan.block_reason
    sent = mutating(api)[before:]
    assert all(r.body.get("dry_run") is True for r in sent) and len(sent) <= 1  # only the save's own preview
    assert clears(api) == []
    voided = events(api, incident_id, AuditEventType.PLAN_VOIDED_CREDENTIALS_CHANGED)
    assert voided == []  # it was QUEUED when the credentials changed: left to the pre-dispatch check
    again = execute(api, incident_id, rid)
    assert again.execution is None or again.execution.outcome == "REFUSED"
    assert clears(api) == []


@pytest.mark.parametrize("status", [401, 403])
def test_I26_a_rejected_preflight_blocks_clears_nothing_and_resets_verification(status):
    api, cid = guided_api()
    incident_id = diagnose(api)
    rid = approve_only(api, incident_id)
    through(api, cid, write_status=status)
    execute(api, incident_id, rid)
    plan = plan_of(api, rid)
    assert plan.execution_status is ExecutionStatus.BLOCKED
    assert f"write credentials rejected by Airflow ({status})" in plan.block_reason
    assert clears(api) == []
    shown = view(api, cid)
    assert shown["write_access"] == "not_verified" and f"({status})" in shown["write_access_detail"]


# ---------------------------------------------------------------- replacing and removing credentials


def test_I26_only_a_human_admin_may_replace_or_remove_write_credentials():
    api, cid = guided_api()
    for who in ("human-engineer", "human-approver", "service-admin"):
        assert put_write(api, cid, NEW_WRITER, who=who).status_code == 403
        assert delete_write(api, cid, who=who).status_code == 403
    assert put_read(api, cid, NEW_READER, who="human-viewer").status_code == 403
    assert put_read(api, cid, NEW_READER, who="human-engineer").status_code == 200


def test_I26_replacing_write_credentials_gives_a_new_version_blocks_unexecuted_plans_and_is_audited():
    api, cid = guided_api()
    incident_id = diagnose(api)
    rid, _ = pending(api, incident_id)
    old = view(api, cid)["credential_version"]
    replaced = put_write(api, cid, NEW_WRITER)
    assert replaced.status_code == 200, replaced.text
    new = view(api, cid)["credential_version"]
    assert new != old
    plan = plan_of(api, rid)
    assert plan.execution_status is ExecutionStatus.BLOCKED and "Airflow credentials changed" in plan.block_reason
    assert api.container.store.get_incident(incident_id).state is IncidentState.BLOCKED
    voided = events(api, incident_id, AuditEventType.PLAN_VOIDED_CREDENTIALS_CHANGED)
    assert voided and voided[-1].payload["reason"] == "Airflow credentials changed"
    event = events(api, f"connection:{cid}", AuditEventType.AIRFLOW_CREDENTIALS_REPLACED)[-1].payload
    assert event == {**event, "by": "human-admin", "connection_id": cid, "credential": "write",
                     "old_version": old, "new_version": new}
    text = json.dumps(event)
    for value in (*WRITER.values(), *NEW_WRITER.values(), fingerprint_of(api, NEW_WRITER)):
        assert value not in text
    assert clears(api) == []


def test_I26_removing_write_credentials_blocks_plans_and_leaves_the_connection_without_write_access():
    api, cid = guided_api()
    incident_id = diagnose(api)
    rid, _ = pending(api, incident_id)
    old = view(api, cid)["credential_version"]
    assert delete_write(api, cid).status_code == 200
    shown = view(api, cid)
    assert shown["write_configured"] is False and shown["write_access"] == "none"
    assert plan_of(api, rid).execution_status is ExecutionStatus.BLOCKED
    event = events(api, f"connection:{cid}", AuditEventType.AIRFLOW_CREDENTIALS_REMOVED)[-1].payload
    assert event["credential"] == "write" and event["old_version"] == old and event["new_version"] == shown[
        "credential_version"] and event["by"] == "human-admin"
    assert delete_write(api, cid).status_code == 409  # nothing left to remove


def test_I26_replacing_read_credentials_blocks_plans_and_the_new_ones_are_used_without_a_restart():
    api, cid = guided_api()
    incident_id = diagnose(api)
    rid, _ = pending(api, incident_id)
    recording = through(api, cid)
    old = view(api, cid)["credential_version"]
    assert put_read(api, cid, NEW_READER).status_code == 200
    assert plan_of(api, rid).execution_status is ExecutionStatus.BLOCKED
    event = events(api, f"connection:{cid}", AuditEventType.AIRFLOW_CREDENTIALS_REPLACED)[-1].payload
    assert event["credential"] == "read" and event["old_version"] == old and event["by"] == "human-engineer"
    assert NEW_READER["password"] not in json.dumps(event)
    recording.auth.clear()
    assert api.post(f"/airflow-connections/{cid}/test", who="human-engineer").json()["ok"] is True
    users = {basic_user(a[2]) for a in recording.auth if a[0] == "GET"}
    assert users == {NEW_READER["username"]}


def test_I26_read_credentials_cannot_be_the_write_account_and_cannot_move_the_connection():
    api, cid = guided_api()
    old = view(api, cid)
    same = put_read(api, cid, {"username": WRITER["username"].upper(), "password": "x-example"})
    assert same.status_code == 422 and "different Airflow account" in same.text
    for extra in ({"base_url": "https://elsewhere.example"}, {"api_version": "v2"}):
        moved = put_read(api, cid, NEW_READER, **extra)
        assert moved.status_code == 422, moved.text
    now = view(api, cid)
    assert now["credential_version"] == old["credential_version"] and now["base_url"] == old["base_url"]
    assert now["api_version"] == old["api_version"]


def test_I26_plans_already_queued_running_or_uncertain_are_left_to_the_executor():
    api, cid = guided_api()
    incident_id = diagnose(api)
    rid, _ = pending(api, incident_id)
    store = api.container.store
    for status in (ExecutionStatus.QUEUED, ExecutionStatus.RUNNING, ExecutionStatus.UNCERTAIN):
        plan = plan_of(api, rid)
        store.save_plan(plan.model_copy(update={"execution_status": status, "action_execution_id": "aex-test"}))
        assert put_write(api, cid, NEW_WRITER if status is not ExecutionStatus.RUNNING else WRITER).status_code == 200
        assert plan_of(api, rid).execution_status is status
    assert events(api, incident_id, AuditEventType.PLAN_VOIDED_CREDENTIALS_CHANGED) == []


# ---------------------------------------------------------------- nothing leaves


def test_I26_no_credential_resolved_value_or_fingerprint_appears_anywhere(caplog, json_logs):
    caplog.set_level(logging.DEBUG)
    api, cid = guided_api(env=REF_ENV)
    _with_reference(api, cid)
    incident_id = diagnose(api)
    rid, body = pending(api, incident_id)
    bodies = [api.post(f"/remediation/{rid}/approve", json=body).text]
    fingerprint = next(a for a in api.container.store.approvals_for(rid)).credential_fingerprint
    assert fingerprint
    for path in ("/airflow-connections", f"/remediation/{rid}", f"/incidents/{incident_id}/audit",
                 f"/incidents/{incident_id}/remediation", f"/incidents/{incident_id}/solution", f"/triage/{incident_id}",
                 f"/audit/verify"):
        bodies.append(api.get(path).text)
    bodies += [test_write(api, cid).text, put_read(api, cid, {"username": "ravi-writer-env",
                                                               "password": "x-example"}).text]
    bodies.append(json.dumps([e.payload for e in api.container.audit_store.all()]))
    bodies.append(caplog.text)
    bodies.append("\n".join(json_logs))  # every JSON log line, extra fields included (tests/log_capture.py)
    assert any('"msg": "' in line for line in json_logs)  # the log check is not vacuous
    bodies.append(json.dumps([n.text() for n in api.console.sent]))
    everything = "\n".join(bodies)
    for value in (fingerprint, REF_ENV["RAVI_WRITE_PASSWORD"], WRITER["password"], GUIDED_READER["password"]):
        assert value not in everything, value


# ---------------------------------------------------------------- B6: the new table needs schema version 2


def test_the_credential_state_table_needs_schema_version_2_or_later():
    from database.schema import SCHEMA_VERSION

    assert SCHEMA_VERSION >= 2


def test_credential_binding_is_immutable():
    binding = CredentialBinding(connection_id="conn-000000000001", credential_version=1, fingerprint="a" * 64)
    with pytest.raises(Exception):
        binding.credential_version = 2  # type: ignore[misc]
    assert "a" * 64 not in repr(binding)
