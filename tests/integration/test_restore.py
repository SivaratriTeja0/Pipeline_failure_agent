"""SPEC Part X, restore (I28): python -m api.cli restore <file>.

Copies a backup into DATABASE_URL (SQLite or PostgreSQL; the suite's store) with the copy-into-an-empty-database
code. Refused, and the target left unchanged, when the target is not empty, the schema version differs, the customer
id differs from the server's DEPLOYMENT_CUSTOMER_ID, or the manifest's SHA-256 does not match the file. Afterwards
the audit chain is verified and reported. It never merges."""

import hashlib
import json
import shutil
import sqlite3
from pathlib import Path

import pytest
from sqlalchemy import select

from api import cli
from core.remediation.audit import verify_audit_chain
from database.backup import RestoreError, backup, manifest_path, restore
from database.models import AuditRow, Base
from database.repository import Database, SqlAuditStore
from database.schema import SCHEMA_VERSION, bind_customer, schema_state
from database.transfer import table_counts
from tests import store_backend
from tests.integration.test_backup import seeded

CUSTOMER = "test-deployment"


def made_backup(tmp_path: Path) -> tuple[Path, dict]:
    api, _ = seeded(tmp_path)
    path = tmp_path / "backup.db"
    manifest = backup(api.container.db, path)
    api.container.db.engine.dispose()
    return path, manifest


def fresh_target() -> Database:
    return Database(store_backend.database_url())  # an empty database in the suite's store


def rows(db: Database) -> dict[str, list[dict]]:
    with db.engine.connect() as conn:
        return {t.name: [dict(r) for r in conn.execute(select(t)).mappings()] for t in Base.metadata.sorted_tables}


def rewrite(path: Path, statement: str, **manifest_changes) -> None:
    """Change the backup file out of band, then give it a manifest that matches it again (a consistent forgery)."""
    with sqlite3.connect(path) as conn:
        conn.execute(statement)
    conn.close()
    manifest = json.loads(manifest_path(path).read_text(encoding="utf-8"))
    manifest.update(sha256=hashlib.sha256(path.read_bytes()).hexdigest(), **manifest_changes)
    manifest_path(path).write_text(json.dumps(manifest), encoding="utf-8")


def test_restore_verifies_audit_chain_and_reports(tmp_path):
    path, manifest = made_backup(tmp_path)
    target = fresh_target()
    result = restore(target, path, customer_id=CUSTOMER)
    assert result.rows == manifest["tables"]
    assert table_counts(target) == manifest["tables"]
    assert result.chain.valid and result.chain.checked == manifest["tables"]["audit_events"]
    assert verify_audit_chain(SqlAuditStore(target).all()).valid
    assert schema_state(target) == (SCHEMA_VERSION, CUSTOMER)
    assert hashlib.sha256(path.read_bytes()).hexdigest() == manifest["sha256"]  # the backup is not changed


def test_restore_reports_a_broken_audit_chain(tmp_path):
    path, _ = made_backup(tmp_path)
    rewrite(path, f"UPDATE {AuditRow.__tablename__} SET data = json_set(data, '$.payload.edited', 1) WHERE seq = 3")
    target = fresh_target()
    result = restore(target, path, customer_id=CUSTOMER)
    assert not result.chain.valid and result.chain.broken_at_seq == 3


def test_restore_refuses_non_empty_target(tmp_path):
    path, _ = made_backup(tmp_path)
    target = fresh_target()
    restore(target, path, customer_id=CUSTOMER)
    before = rows(target)
    with pytest.raises(RestoreError, match="not empty"):
        restore(target, path, customer_id=CUSTOMER)
    assert rows(target) == before  # never merges


def test_restore_refuses_other_schema_version(tmp_path):
    path, _ = made_backup(tmp_path)
    target = fresh_target()
    before = rows(target)
    older = tmp_path / "older.db"
    shutil.copy(path, older)
    shutil.copy(manifest_path(path), manifest_path(older))
    rewrite(older, f"UPDATE schema_version SET version = {SCHEMA_VERSION - 1}", schema_version=SCHEMA_VERSION - 1)
    with pytest.raises(RestoreError, match="schema version"):
        restore(target, older, customer_id=CUSTOMER)
    newer = tmp_path / "newer.db"
    shutil.copy(path, newer)
    shutil.copy(manifest_path(path), manifest_path(newer))
    rewrite(newer, "SELECT 1", schema_version=SCHEMA_VERSION + 1)  # the manifest disagrees with this build
    with pytest.raises(RestoreError, match="schema version"):
        restore(target, newer, customer_id=CUSTOMER)
    assert rows(target) == before


def test_restore_refuses_other_customer_id(tmp_path):
    path, _ = made_backup(tmp_path)
    target = fresh_target()
    before = rows(target)
    with pytest.raises(RestoreError, match="customer"):
        restore(target, path, customer_id="another-customer")
    assert rows(target) == before
    bound = fresh_target()  # a target already bound to another customer is refused too
    bind_customer(bound, "another-customer")
    with pytest.raises(RestoreError, match="customer"):
        restore(bound, path, customer_id=CUSTOMER)
    forged = tmp_path / "forged.db"  # the file's own record must agree with its manifest
    shutil.copy(path, forged)
    shutil.copy(manifest_path(path), manifest_path(forged))
    rewrite(forged, "UPDATE schema_version SET customer_id = 'another-customer'")
    with pytest.raises(RestoreError, match="customer"):
        restore(target, forged, customer_id=CUSTOMER)
    assert rows(target) == before


def test_restore_refuses_a_backup_whose_checksum_differs(tmp_path):
    path, _ = made_backup(tmp_path)
    target = fresh_target()
    before = rows(target)
    with path.open("ab") as fh:
        fh.write(b"\0")
    with pytest.raises(RestoreError, match="SHA-256"):
        restore(target, path, customer_id=CUSTOMER)
    manifest_path(path).unlink()
    with pytest.raises(RestoreError, match="manifest"):
        restore(target, path, customer_id=CUSTOMER)
    with pytest.raises(RestoreError, match="not found"):
        restore(target, tmp_path / "missing.db", customer_id=CUSTOMER)
    assert rows(target) == before


def test_cli_restore(tmp_path, monkeypatch, capsys):
    path, manifest = made_backup(tmp_path)
    url = f"sqlite:///{(tmp_path / 'restored.db').as_posix()}"
    monkeypatch.setattr(cli, "load_dotenv", lambda *a, **k: None)
    monkeypatch.setenv("DATABASE_URL", url)
    monkeypatch.setenv("DEPLOYMENT_CUSTOMER_ID", CUSTOMER)
    monkeypatch.setenv("DEMO_MODE", "false")
    assert cli.main(["restore", str(path)]) == 0
    out = capsys.readouterr().out
    assert "audit chain verified" in out and f"{manifest['tables']['audit_events']} event(s)" in out
    assert cli.main(["restore", str(path)]) == 1
    assert "not empty" in capsys.readouterr().err
    monkeypatch.setenv("DEPLOYMENT_CUSTOMER_ID", "another-customer")
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{(tmp_path / 'other.db').as_posix()}")
    assert cli.main(["restore", str(path)]) == 1
    assert "customer" in capsys.readouterr().err
