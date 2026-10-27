"""SPEC Part O (user management), L5, A8, I27: the first admin comes only from the CLI and only when no enabled HUMAN
ADMIN exists, with a prompted password that is never an argument, an environment variable, printed, logged or
audited. A HUMAN ADMIN manages principals through /principals: one-time passwords shown once and changed at the next
sign-in; disabling ends every session and token at once and re-enabling revives none; the last enabled HUMAN ADMIN
cannot be disabled or lose ADMIN; no ADMIN changes their own roles or disables themselves; grants record who gave
them; identity in a body is ignored and logged; every change is audited without a secret; nothing deletes a
principal, and SERVICE principals come only from the CLI."""

import json

import pytest

from core.models.enums import AuditEventType, PrincipalType, Role
from security.auth import OPERATOR_CLI, PasswordLogin, TokenAuthProvider
from tests.api_helpers import build_api
from tests.log_capture import json_logs  # noqa: F401 - a fixture, used by name

E = AuditEventType
CLI_PASSWORD = "test-only-operator-passphrase-7"


def events(api, principal_id, kind=None):
    trail = api.container.audit_store.for_incident(f"auth:{principal_id}")
    return [e for e in trail if kind is None or e.event_type is kind]


def create(api, principal_id, *roles, who="human-admin", **extra):
    return api.post("/principals", who=who, json={"principal_id": principal_id,
                                                  "roles": [r.value for r in roles], **extra})


def sign_in(api, principal_id, password):
    return api.client.post("/auth/login", json={"principal_id": principal_id, "password": password})


def bearer(token):
    return {"Authorization": f"Bearer {token}"}


def active_user(api, principal_id, *roles):
    """A principal created through the API who has replaced the one-time password; returns (password, session)."""
    one_time = create(api, principal_id, *roles).json()["one_time_password"]
    first = sign_in(api, principal_id, one_time).json()["token"]
    chosen = f"{principal_id}-chosen-passphrase-1"
    changed = api.client.post("/auth/password", headers=bearer(first),
                              json={"current_password": one_time, "new_password": chosen})
    assert changed.status_code == 200, changed.text
    return chosen, sign_in(api, principal_id, chosen).json()["token"]


def second_admin(api, name="admin-two"):
    _, session = active_user(api, name, Role.ADMIN)
    api.tokens[name] = session
    return name


# ---------------------------------------------------------------- the CLI: the first admin


@pytest.fixture
def cli_db(tmp_path, monkeypatch):
    from api import cli
    from database.repository import Database
    from tests import store_backend

    monkeypatch.setattr(cli, "load_dotenv", lambda *a, **k: None)
    url = f"sqlite:///{(tmp_path / 'cli.db').as_posix()}"
    monkeypatch.setenv("DATABASE_URL", url)
    db = Database(url)
    store_backend.track(db)
    prompts: list[str] = []

    def getpass(prompt=""):
        prompts.append(prompt)
        return CLI_PASSWORD

    monkeypatch.setattr("getpass.getpass", getpass)
    return cli, db, prompts


def cli_trail(db, principal_id):
    from database.repository import SqlAuditStore

    return [e for e in SqlAuditStore(db).all() if e.incident_id == f"auth:{principal_id}"]


def test_bootstrap_admin_creates_one_human_admin_when_none_exists(cli_db):
    from database.repository import SqlCredentialStore, SqlPrincipalStore

    cli, db, _ = cli_db
    assert cli.main(["bootstrap-admin", "--id", "customer-admin"]) == 0
    store = SqlPrincipalStore(db)
    stored = store.find_by_id("customer-admin")
    assert stored is not None and not stored.disabled
    assert stored.principal.principal_type is PrincipalType.HUMAN and stored.principal.roles == {Role.ADMIN}
    assert store.ids() == ["customer-admin"]
    signed_in = PasswordLogin(store, SqlCredentialStore(db)).login("customer-admin", CLI_PASSWORD)
    assert signed_in.principal.principal_id == "customer-admin"
    [created] = cli_trail(db, "customer-admin")
    assert created.event_type is E.PRINCIPAL_CREATED and created.payload["by"] == OPERATOR_CLI
    assert created.payload["roles"] == ["ADMIN"] and created.payload["principal_type"] == "HUMAN"


def test_bootstrap_admin_refused_when_an_enabled_human_admin_exists(cli_db, capsys):
    from database.repository import SqlPrincipalStore

    cli, db, _ = cli_db
    # A SERVICE ADMIN and a disabled HUMAN ADMIN do not count: the first admin may still be created.
    assert cli.main(["create-principal", "--id", "robot", "--type", "SERVICE", "--roles", "ADMIN"]) == 0
    assert cli.main(["create-principal", "--id", "old-admin", "--type", "HUMAN", "--roles", "ENGINEER"]) == 0
    assert cli.main(["disable-principal", "--id", "old-admin"]) == 0
    assert cli.main(["set-roles", "--id", "old-admin", "--roles", "ADMIN"]) == 0  # a disabled HUMAN ADMIN
    assert cli.main(["bootstrap-admin", "--id", "first-admin"]) == 0
    capsys.readouterr()
    before = len(cli_trail(db, "second-admin"))
    assert cli.main(["bootstrap-admin", "--id", "second-admin"]) == 1
    err = capsys.readouterr().err
    assert "refused" in err and "first-admin" not in err  # names no one
    assert SqlPrincipalStore(db).find_by_id("second-admin") is None
    assert len(cli_trail(db, "second-admin")) == before == 0


def test_bootstrap_admin_has_no_password_argument_or_env_and_prompts_twice(cli_db, monkeypatch, capsys):
    from database.repository import SqlPrincipalStore

    cli, db, prompts = cli_db
    with pytest.raises(SystemExit):
        cli.main(["bootstrap-admin", "--id", "customer-admin", "--password", CLI_PASSWORD])
    for name in ("BOOTSTRAP_ADMIN_PASSWORD", "ADMIN_PASSWORD", "PASSWORD", "TRIAGE_ADMIN_PASSWORD"):
        monkeypatch.setenv(name, "from-the-environment-123")
    assert cli.main(["bootstrap-admin", "--id", "customer-admin"]) == 0
    assert len(prompts) == 2  # asked, then asked again to repeat it
    # The environment was not used: the prompted value is the password.
    from database.repository import SqlCredentialStore

    PasswordLogin(SqlPrincipalStore(db), SqlCredentialStore(db)).login("customer-admin", CLI_PASSWORD)
    # Two different answers: refused, nothing created.
    answers = iter(["first-answer-passphrase", "different-passphrase"])
    monkeypatch.setattr("getpass.getpass", lambda prompt="": next(answers))
    capsys.readouterr()
    assert cli.main(["bootstrap-admin", "--id", "never-created"]) == 1
    assert SqlPrincipalStore(db).find_by_id("never-created") is None


def test_bootstrap_admin_password_never_printed_logged_or_audited(cli_db, capsys, caplog, json_logs):
    cli, db, _ = cli_db
    assert cli.main(["bootstrap-admin", "--id", "customer-admin"]) == 0
    captured = capsys.readouterr()
    payloads = json.dumps([e.payload for e in cli_trail(db, "customer-admin")])
    for where in (captured.out, captured.err, caplog.text, "\n".join(json_logs), payloads):
        assert CLI_PASSWORD not in where
    assert "token" not in captured.out.lower()  # no bearer token is issued for the first admin either


# ---------------------------------------------------------------- the API: who may manage principals


ENDPOINTS = [("GET", "/principals", None), ("POST", "/principals", {"principal_id": "x1", "roles": ["VIEWER"]}),
             ("PUT", "/principals/human-viewer/roles", {"roles": ["ENGINEER"]}),
             ("POST", "/principals/human-viewer/disable", None), ("POST", "/principals/human-viewer/enable", None),
             ("POST", "/principals/human-viewer/reset-password", None)]


def test_users_endpoints_refuse_non_admin_and_service_principals():
    api = build_api()
    for method, path, body in ENDPOINTS:
        assert api.client.request(method, path, json=body).status_code == 401
        for who in ("human-viewer", "human-engineer", "human-approver", "alice", "service-admin"):
            response = api.client.request(method, path, headers=api.h(who), json=body)
            assert response.status_code == 403, (method, path, who, response.text)
    assert api.container.principals.find_by_id("x1") is None
    assert api.container.principals.find_by_id("human-viewer").principal.roles == {Role.VIEWER}
    assert not api.container.principals.find_by_id("human-viewer").disabled


def test_create_and_reset_return_one_time_password_once_and_never_again(json_logs):
    api = build_api()
    created = create(api, "dora", Role.APPROVER)
    assert created.status_code == 201, created.text
    first = created.json()["one_time_password"]
    assert len(first) >= 12 and created.json()["must_change_password"] is True
    reset = api.post("/principals/dora/reset-password", who="human-admin")
    assert reset.status_code == 200, reset.text
    second = reset.json()["one_time_password"]
    assert second != first
    assert sign_in(api, "dora", first).status_code == 401  # the reset replaced it
    assert sign_in(api, "dora", second).status_code == 200
    listing = api.get("/principals", who="human-admin").text
    payloads = json.dumps([e.payload for e in events(api, "dora")])
    stored = api.container.login._credentials.get_credential("dora").password_hash
    for where in (listing, payloads, "\n".join(json_logs), stored):
        assert first not in where and second not in where


def test_one_time_password_allows_only_change_password_until_changed():
    api = build_api()
    one_time = create(api, "dora", Role.ENGINEER).json()["one_time_password"]
    signed_in = sign_in(api, "dora", one_time)
    assert signed_in.json()["must_change_password"] is True
    session = signed_in.json()["token"]
    for method, path in (("GET", "/me"), ("GET", "/pipelines"), ("GET", "/reports"), ("POST", "/auth/logout")):
        refused = api.client.request(method, path, headers=bearer(session))
        assert refused.status_code == 403 and "change your password" in refused.json()["detail"], (path, refused.text)
    changed = api.client.post("/auth/password", headers=bearer(session),
                              json={"current_password": one_time, "new_password": "dora-test-only-passphrase"})
    assert changed.status_code == 200, changed.text
    again = sign_in(api, "dora", "dora-test-only-passphrase")
    assert again.json()["must_change_password"] is False
    assert api.client.get("/me", headers=bearer(again.json()["token"])).status_code == 200


# ---------------------------------------------------------------- disabling is immediate


def test_disable_refuses_existing_session_on_next_request():
    api = build_api()
    _, session = active_user(api, "dora", Role.ENGINEER)
    assert api.client.get("/me", headers=bearer(session)).status_code == 200
    assert api.post("/principals/dora/disable", who="human-admin").status_code == 200
    assert api.client.get("/me", headers=bearer(session)).status_code == 401


def test_disable_refuses_existing_bearer_token_on_next_request():
    api = build_api()
    assert api.get("/me", who="human-engineer").status_code == 200
    assert api.post("/principals/human-engineer/disable", who="human-admin").status_code == 200
    assert api.get("/me", who="human-engineer").status_code == 401


def test_reenable_does_not_revive_old_sessions_or_tokens():
    api = build_api()
    password, session = active_user(api, "dora", Role.ENGINEER)
    old_token = api.tokens["human-engineer"]
    for who in ("dora", "human-engineer"):
        assert api.post(f"/principals/{who}/disable", who="human-admin").status_code == 200
        assert api.post(f"/principals/{who}/enable", who="human-admin").status_code == 200
    assert api.client.get("/me", headers=bearer(session)).status_code == 401
    assert api.client.get("/me", headers=bearer(old_token)).status_code == 401
    fresh = sign_in(api, "dora", password)
    assert fresh.status_code == 200 and api.client.get("/me", headers=bearer(fresh.json()["token"])).status_code == 200


# ---------------------------------------------------------------- the last admin, and no change to oneself


def test_last_enabled_human_admin_cannot_be_disabled(cli_db, capsys):
    from database.repository import SqlPrincipalStore

    cli, db, _ = cli_db
    assert cli.main(["bootstrap-admin", "--id", "only-admin"]) == 0
    before = len(cli_trail(db, "only-admin"))
    capsys.readouterr()
    assert cli.main(["disable-principal", "--id", "only-admin"]) == 1
    assert "last enabled HUMAN ADMIN" in capsys.readouterr().err
    assert not SqlPrincipalStore(db).find_by_id("only-admin").disabled
    assert len(cli_trail(db, "only-admin")) == before
    api = build_api()  # through the API the only admin is the caller: refused too, nothing recorded
    refused = api.post("/principals/human-admin/disable", who="human-admin")
    assert refused.status_code == 409 and not api.container.principals.find_by_id("human-admin").disabled
    assert events(api, "human-admin", E.PRINCIPAL_DISABLED) == []


def test_last_enabled_human_admin_cannot_lose_admin(cli_db, capsys):
    from database.repository import SqlPrincipalStore

    cli, db, _ = cli_db
    assert cli.main(["bootstrap-admin", "--id", "only-admin"]) == 0
    capsys.readouterr()
    assert cli.main(["set-roles", "--id", "only-admin", "--roles", "ENGINEER"]) == 1
    assert "last enabled HUMAN ADMIN" in capsys.readouterr().err
    assert SqlPrincipalStore(db).find_by_id("only-admin").principal.roles == {Role.ADMIN}
    # Keeping ADMIN while adding a role is allowed.
    assert cli.main(["set-roles", "--id", "only-admin", "--roles", "ADMIN,APPROVER"]) == 0
    api = build_api()
    refused = api.client.put("/principals/human-admin/roles", headers=api.h("human-admin"), json={"roles": ["VIEWER"]})
    assert refused.status_code == 409
    assert api.container.principals.find_by_id("human-admin").principal.roles == {Role.ADMIN}


def test_admin_cannot_change_own_roles_or_disable_self():
    api = build_api()
    second_admin(api)  # not the last admin: the refusal is about changing oneself
    roles = api.client.put("/principals/admin-two/roles", headers=api.h("admin-two"),
                           json={"roles": ["ADMIN", "APPROVER"]})
    assert roles.status_code == 409 and "own" in roles.json()["detail"]
    disable = api.post("/principals/admin-two/disable", who="admin-two")
    assert disable.status_code == 409 and "yourself" in disable.json()["detail"]
    stored = api.container.principals.find_by_id("admin-two")
    assert stored.principal.roles == {Role.ADMIN} and not stored.disabled
    assert events(api, "admin-two", E.PRINCIPAL_ROLES_CHANGED) == events(api, "admin-two", E.PRINCIPAL_DISABLED) == []
    # Another admin may change them.
    assert api.post("/principals/admin-two/disable", who="human-admin").status_code == 200


# ---------------------------------------------------------------- grants, identity, audit


def test_role_grants_record_granting_admin_and_creator():
    api = build_api()
    second_admin(api)
    assert create(api, "dora", Role.APPROVER).status_code == 201
    updated = api.client.put("/principals/dora/roles", headers=api.h("admin-two"),
                             json={"roles": ["APPROVER", "ENGINEER"]})
    assert updated.status_code == 200, updated.text
    grants = api.container.auth.grants("dora")
    assert grants.created_by == "human-admin"
    assert grants.granted(Role.APPROVER) == "human-admin" and grants.granted(Role.ENGINEER) == "admin-two"
    row = next(p for p in api.get("/principals", who="human-admin").json()["principals"] if p["principal_id"] == "dora")
    assert row["created_by"] == "human-admin"
    assert row["role_granted_by"] == {"APPROVER": "human-admin", "ENGINEER": "admin-two"}
    assert row["enabled"] is True and row["principal_type"] == "HUMAN" and row["roles"] == ["APPROVER", "ENGINEER"]


def test_identity_in_users_request_body_ignored_and_logged_suspicious(json_logs):
    api = build_api()
    claimed = {"by": "mallory", "created_by": "mallory", "granted_by": "mallory", "actor": "HUMAN:mallory"}
    assert create(api, "dora", Role.APPROVER, **claimed).status_code == 201
    roles = api.client.put("/principals/dora/roles", headers=api.h("human-admin"),
                           json={"roles": ["APPROVER", "ENGINEER"], "by": "mallory"})
    assert roles.status_code == 200
    grants = api.container.auth.grants("dora")
    assert grants.created_by == "human-admin" and "mallory" not in grants.role_granted_by.values()
    assert all(e.payload["by"] == "human-admin" for e in events(api, "dora"))
    logged = "\n".join(json_logs)
    assert "principal_request_identity_ignored" in logged and "created_by" in logged


def test_every_principal_change_audited_without_password_or_token(cli_db, capsys):
    api = build_api()
    created = create(api, "dora", Role.APPROVER).json()["one_time_password"]
    assert api.client.put("/principals/dora/roles", headers=api.h("human-admin"),
                          json={"roles": ["ENGINEER"]}).status_code == 200
    assert api.post("/principals/dora/disable", who="human-admin").status_code == 200
    assert api.post("/principals/dora/enable", who="human-admin").status_code == 200
    reset = api.post("/principals/dora/reset-password", who="human-admin").json()["one_time_password"]
    trail = events(api, "dora")
    assert [e.event_type for e in trail] == [E.PRINCIPAL_CREATED, E.PRINCIPAL_ROLES_CHANGED, E.PRINCIPAL_DISABLED,
                                             E.PRINCIPAL_ENABLED, E.PASSWORD_RESET]
    assert all(e.payload["by"] == "human-admin" and e.payload["principal_id"] == "dora" for e in trail)
    assert all(e.actor == "HUMAN:human-admin" for e in trail)
    assert trail[1].payload["added"] == ["ENGINEER"] and trail[1].payload["removed"] == ["APPROVER"]
    text = json.dumps([e.payload for e in trail])
    assert created not in text and reset not in text and "password_hash" not in text and "scrypt" not in text

    cli, db, _ = cli_db  # and the same through the CLI, each change type
    assert cli.main(["bootstrap-admin", "--id", "first-admin"]) == 0
    assert cli.main(["create-principal", "--id", "zoe", "--type", "HUMAN", "--roles", "APPROVER"]) == 0
    token = capsys.readouterr().out.rsplit(" ", 1)[-1].strip()
    assert cli.main(["set-roles", "--id", "zoe", "--roles", "APPROVER,ENGINEER"]) == 0
    assert cli.main(["set-password", "--id", "zoe"]) == 0
    assert cli.main(["disable-principal", "--id", "zoe"]) == 0
    assert cli.main(["enable-principal", "--id", "zoe"]) == 0
    kinds = [e.event_type for e in cli_trail(db, "zoe")]
    assert kinds == [E.PRINCIPAL_CREATED, E.PRINCIPAL_ROLES_CHANGED, E.PASSWORD_CHANGED, E.PRINCIPAL_DISABLED,
                     E.PRINCIPAL_ENABLED]
    cli_text = json.dumps([e.payload for e in cli_trail(db, "zoe") + cli_trail(db, "first-admin")])
    assert token not in cli_text and CLI_PASSWORD not in cli_text


def test_no_endpoint_deletes_a_principal():
    api = build_api()
    routes = [(m, r.path) for r in api.client.app.routes for m in getattr(r, "methods", ()) or ()]
    assert not [(m, p) for m, p in routes if m == "DELETE" and ("principal" in p or "/me" in p or "user" in p)]
    response = api.client.delete("/principals/human-viewer", headers=api.h("human-admin"))
    assert response.status_code in (404, 405)
    assert api.container.principals.find_by_id("human-viewer") is not None


def test_service_principals_cannot_be_created_through_the_api():
    api = build_api()
    response = create(api, "robot-two", Role.ENGINEER, principal_type="SERVICE")
    assert response.status_code == 422 and "CLI" in response.json()["detail"]
    assert api.container.principals.find_by_id("robot-two") is None
    plain = create(api, "dora", Role.ENGINEER)  # without a type: always HUMAN
    assert plain.status_code == 201
    assert api.container.principals.find_by_id("dora").principal.principal_type is PrincipalType.HUMAN
    assert isinstance(api.container.auth, TokenAuthProvider)
