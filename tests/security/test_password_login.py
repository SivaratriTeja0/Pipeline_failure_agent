"""Password sign-in for the UI (token auth provider): passwords and session tokens are stored only as
hashes, sessions expire and can be revoked, repeated failures lock the account, SERVICE principals can
never sign in with a password, and a session principal is still subject to every approval rule."""

import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from core.models.enums import PrincipalType, Role
from security.auth import (
    InMemoryCredentialStore,
    InMemoryPrincipalStore,
    LoginError,
    PasswordLogin,
    PasswordPolicyError,
    TokenAuthProvider,
    create_principal,
    hash_password,
    verify_password,
)
from tests.api_helpers import build_api

PASSWORD = "correct horse battery staple"


class Headers:
    def __init__(self, token: str) -> None:
        self.headers = {"Authorization": f"Bearer {token}"}


class FakeClock:
    def __init__(self) -> None:
        self.now = datetime(2026, 10, 9, 9, 0, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        return self.now


def make_login(**kw):
    principals = InMemoryPrincipalStore()
    create_principal(principals, "alice", PrincipalType.HUMAN, frozenset({Role.APPROVER}))
    create_principal(principals, "robot", PrincipalType.SERVICE, frozenset({Role.ENGINEER}))
    credentials = InMemoryCredentialStore()
    clock = FakeClock()
    login = PasswordLogin(principals, credentials, clock=clock, **kw)
    return login, principals, credentials, clock


# ---------------------------------------------------------------- unit: hashing, policy, sessions


def test_password_hash_is_salted_scrypt_and_verifies():
    first, second = hash_password(PASSWORD), hash_password(PASSWORD)
    assert first.startswith("scrypt$") and first != second  # random salt
    assert PASSWORD not in first
    assert verify_password(PASSWORD, first) and not verify_password("wrong password!!", first)
    assert not verify_password(PASSWORD, "garbage") and not verify_password(PASSWORD, "md5$x$y$z$a$b")


@pytest.mark.parametrize("principal_id, password, message", [
    ("robot", PASSWORD, "SERVICE"),
    ("alice", "short", "at least"),
    ("nobody", PASSWORD, "unknown principal"),
])
def test_set_password_refusals(principal_id, password, message):
    login, *_ = make_login()
    with pytest.raises(PasswordPolicyError, match=message):
        login.set_password(principal_id, password)


def test_login_issues_a_session_that_authenticates_as_the_human():
    login, principals, credentials, _ = make_login()
    login.set_password("alice", PASSWORD)
    result = login.login("alice", PASSWORD)
    principal = TokenAuthProvider(principals, sessions=login).authenticate(Headers(result.token))
    assert principal is not None and principal.principal_id == "alice"
    assert principal.principal_type is PrincipalType.HUMAN and principal.auth_method == "password"
    stored = json.dumps([c.model_dump(mode="json") for c in credentials.credentials.values()]
                        + [s.model_dump(mode="json") for s in credentials.sessions.values()])
    assert PASSWORD not in stored and result.token not in stored  # hashes only


def test_session_expires_and_logout_revokes():
    login, principals, _, clock = make_login(session_ttl_minutes=30)
    login.set_password("alice", PASSWORD)
    provider = TokenAuthProvider(principals, sessions=login)
    first = login.login("alice", PASSWORD)
    clock.now += timedelta(minutes=31)
    assert provider.authenticate(Headers(first.token)) is None  # expired
    second = login.login("alice", PASSWORD)
    assert login.logout(second.token) is True
    assert provider.authenticate(Headers(second.token)) is None  # revoked


def test_password_change_and_disabling_end_sessions():
    login, principals, _, _ = make_login()
    provider = TokenAuthProvider(principals, sessions=login)
    login.set_password("alice", PASSWORD)
    token = login.login("alice", PASSWORD).token
    login.set_password("alice", PASSWORD + " v2")
    assert provider.authenticate(Headers(token)) is None
    token = login.login("alice", PASSWORD + " v2").token
    principals.update("alice", disabled=True)
    assert provider.authenticate(Headers(token)) is None
    with pytest.raises(LoginError):
        login.login("alice", PASSWORD + " v2")


def test_repeated_failures_lock_the_account_even_for_the_right_password():
    login, _, _, clock = make_login(max_failures=3, lockout_minutes=15)
    login.set_password("alice", PASSWORD)
    for _ in range(2):
        with pytest.raises(LoginError) as exc:
            login.login("alice", "wrong password!!")
        assert not exc.value.locked
    with pytest.raises(LoginError) as exc:
        login.login("alice", "wrong password!!")
    assert exc.value.locked
    with pytest.raises(LoginError) as exc:
        login.login("alice", PASSWORD)
    assert exc.value.locked
    clock.now += timedelta(minutes=16)
    assert login.login("alice", PASSWORD).principal.principal_id == "alice"


def test_service_principals_and_unknown_users_cannot_sign_in():
    login, _, credentials, _ = make_login()
    for who in ("robot", "nobody"):
        with pytest.raises(LoginError, match="invalid credentials"):
            login.login(who, PASSWORD)
    assert credentials.sessions == {}


# ---------------------------------------------------------------- API


def signed_in(api, who="alice"):
    api.container.login.set_password(who, PASSWORD)
    response = api.client.post("/auth/login", json={"principal_id": who, "password": PASSWORD})
    assert response.status_code == 200, response.text
    return response.json()


def test_login_endpoint_session_reaches_the_api_and_storage_holds_hashes_only():
    api = build_api()
    body = signed_in(api)
    me = api.client.get("/me", headers={"Authorization": f"Bearer {body['token']}"}).json()
    assert me["principal_id"] == "alice" and me["auth_method"] == "password"
    assert body["principal"]["can_approve"] is True and body["expires_at"]
    with api.container.db.engine.connect() as conn:
        stored = json.dumps([list(r) for t in ("credentials", "sessions")
                             for r in conn.execute(text(f"SELECT * FROM {t}"))])
    assert PASSWORD not in stored and body["token"] not in stored
    events = api.get("/incidents/auth:alice/audit", who="human-admin").json()["events"]
    assert [e["event_type"] for e in events] == ["LOGIN_SUCCEEDED"]


def test_login_failures_are_generic_audited_and_lock_out():
    api = build_api()
    api.container.login.set_password("alice", PASSWORD)
    unknown = api.client.post("/auth/login", json={"principal_id": "mallory", "password": PASSWORD})
    assert unknown.status_code == 401 and unknown.json()["detail"] == "invalid credentials"
    statuses = [api.client.post("/auth/login", json={"principal_id": "alice", "password": "nope nope nope"}).status_code
                for _ in range(5)]
    assert statuses == [401, 401, 401, 401, 429]
    locked = api.client.post("/auth/login", json={"principal_id": "alice", "password": PASSWORD})
    assert locked.status_code == 429
    events = api.get("/incidents/auth:alice/audit", who="human-admin").json()["events"]
    assert {e["event_type"] for e in events} == {"AUTH_FAILURE"}


def test_login_rejects_extra_fields_and_logout_revokes_the_session():
    api = build_api()
    api.container.login.set_password("alice", PASSWORD)
    sneaky = api.client.post("/auth/login", json={"principal_id": "alice", "password": PASSWORD, "roles": ["ADMIN"]})
    assert sneaky.status_code == 422
    token = signed_in(api)["token"]
    auth = {"Authorization": f"Bearer {token}"}
    assert api.client.post("/auth/logout", headers=auth).json() == {"signed_out": True}
    assert api.client.get("/me", headers=auth).status_code == 401


def test_login_is_unavailable_with_demo_auth():
    api = build_api(demo_auth=True)
    assert api.client.post("/auth/login", json={"principal_id": "demo-admin", "password": PASSWORD}).status_code == 404


def test_session_principal_approves_under_the_same_rules_as_any_human():
    api = build_api()
    incident_id, view = api.hero_plan()
    token = signed_in(api)["token"]  # alice is a listed approver
    response = api.client.post(f"/remediation/{view['plan']['remediation_id']}/approve",
                               headers={"Authorization": f"Bearer {token}"},
                               json={**api.approval_body(view), "approved_by": "someone-else"})
    assert response.status_code == 200, response.text
    plan = api.plan(incident_id)["plan"]
    assert plan["approved_by"] == ["alice"]  # from the session, never from the body
