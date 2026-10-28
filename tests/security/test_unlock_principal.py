"""SPEC Part M (Unlocking): python -m api.cli unlock-principal --id <account> clears the lock and the failure count
without changing the password, and is audited (ACCOUNT_UNLOCKED, by "operator (CLI)", with the number of failures
cleared and when the lock was set; never the password). Someone who can run the CLI already has server access."""

import json

import pytest

from core.models.enums import AuditEventType
from security.auth import OPERATOR_CLI, LoginError, PasswordLogin

PASSWORD = "test-only-unlock-passphrase"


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
    monkeypatch.setattr("getpass.getpass", lambda prompt="": PASSWORD)
    assert cli.main(["create-principal", "--id", "zoe", "--type", "HUMAN", "--roles", "ENGINEER"]) == 0
    assert cli.main(["set-password", "--id", "zoe"]) == 0
    return cli, db


def login(db) -> PasswordLogin:
    from database.repository import SqlCredentialStore, SqlPrincipalStore

    return PasswordLogin(SqlPrincipalStore(db), SqlCredentialStore(db))


def trail(db, kind):
    from database.repository import SqlAuditStore

    return [e for e in SqlAuditStore(db).all() if e.incident_id == "auth:zoe" and e.event_type is kind]


def test_unlock_principal_clears_the_lock_without_changing_the_password_and_is_audited(cli_db, capsys):
    cli, db = cli_db
    before = login(db)._credentials.get_credential("zoe").password_hash
    for _ in range(5):
        with pytest.raises(LoginError):
            login(db).login("zoe", "wrong-test-only-pw")
    with pytest.raises(LoginError, match="locked"):
        login(db).login("zoe", PASSWORD)
    capsys.readouterr()
    assert cli.main(["unlock-principal", "--id", "zoe"]) == 0
    out = capsys.readouterr().out
    assert "unlocked zoe" in out and PASSWORD not in out
    assert login(db).login("zoe", PASSWORD).principal.principal_id == "zoe"  # the same password works again
    assert login(db)._credentials.get_credential("zoe").password_hash == before  # not changed
    [event] = trail(db, AuditEventType.ACCOUNT_UNLOCKED)
    assert event.payload["by"] == OPERATOR_CLI and event.payload["principal_id"] == "zoe"
    assert event.payload["failures_cleared"] == 5 and event.payload["locked_at"] is not None
    text = json.dumps(event.payload)
    assert PASSWORD not in text and before not in text and "scrypt" not in text


def test_unlocking_an_account_with_some_failures_but_no_lock(cli_db):
    cli, db = cli_db
    for _ in range(2):
        with pytest.raises(LoginError):
            login(db).login("zoe", "wrong-test-only-pw")
    assert cli.main(["unlock-principal", "--id", "zoe"]) == 0
    [event] = trail(db, AuditEventType.ACCOUNT_UNLOCKED)
    assert event.payload["failures_cleared"] == 2 and event.payload["locked_at"] is None


def test_unlock_refuses_an_unknown_principal_or_one_without_a_password(cli_db, capsys):
    cli, db = cli_db
    assert cli.main(["unlock-principal", "--id", "nobody"]) == 1
    assert cli.main(["create-principal", "--id", "robot", "--type", "SERVICE", "--roles", "VIEWER"]) == 0
    capsys.readouterr()
    assert cli.main(["unlock-principal", "--id", "robot"]) == 1
    assert "refused" in capsys.readouterr().err
    assert trail(db, AuditEventType.ACCOUNT_UNLOCKED) == []
