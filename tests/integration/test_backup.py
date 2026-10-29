"""SPEC Part X, backup (I28): python -m api.cli backup <file>.

SQLite: a consistent copy through SQLite's online backup, plus <file>.manifest.json with the schema version,
DEPLOYMENT_CUSTOMER_ID, the time, each table's row count and the file's SHA-256. PostgreSQL: refused, naming the
README's pg_dump command. Credentials stay encrypted, and SECRETS_ENCRYPTION_KEY is never in the file or the
manifest."""

import base64
import hashlib
import json
from pathlib import Path

import pytest

from api import cli
from core.remediation.audit import verify_audit_chain
from database.backup import BackupError, backup, manifest_path
from database.repository import Database, SqlAuditStore
from database.schema import SCHEMA_VERSION, schema_state
from database.transfer import table_counts
from tests.api_helpers import build_api
from tests.integration.test_guided_fix import KEY

READ_PASSWORD = "reader-password-example"


def seeded(tmp_path: Path):
    """A SQLite deployment with a hero plan and a connection whose typed read password is stored encrypted."""
    url = f"sqlite:///{(tmp_path / 'deployment.db').as_posix()}"
    api = build_api(env={"DATABASE_URL": url, "SECRETS_ENCRYPTION_KEY": KEY})
    api.hero_plan()
    created = api.post("/airflow-connections", who="human-engineer", json={
        "name": "Staging Airflow", "base_url": "http://fake-airflow", "environment": "development",
        "username": "reader", "password": READ_PASSWORD})
    assert created.status_code == 201, created.text
    return api, url


def test_backup_manifest_has_schema_version_and_customer_id(tmp_path):
    api, _ = seeded(tmp_path)
    source = api.container.db
    before = table_counts(source)
    target = tmp_path / "backups" / "triage-2026-10-29.db"
    target.parent.mkdir()
    manifest = backup(source, target)

    assert manifest_path(target) == Path(str(target) + ".manifest.json")
    assert json.loads(manifest_path(target).read_text(encoding="utf-8")) == manifest
    assert manifest["schema_version"] == SCHEMA_VERSION
    assert manifest["customer_id"] == schema_state(source)[1] == "test-deployment"
    assert manifest["sha256"] == hashlib.sha256(target.read_bytes()).hexdigest()
    assert manifest["created_at"] and manifest["format"] == "triage-backup/1"

    copy = Database(f"sqlite:///{target.as_posix()}")
    assert manifest["tables"] == table_counts(copy) == before  # every row, nothing more
    assert schema_state(copy) == (SCHEMA_VERSION, "test-deployment")
    assert SqlAuditStore(copy).all() == SqlAuditStore(source).all()
    assert verify_audit_chain(SqlAuditStore(copy).all()).valid
    copy.engine.dispose()
    assert table_counts(source) == before  # the source is unchanged


def test_backup_never_contains_the_encryption_key(tmp_path):
    api, _ = seeded(tmp_path)
    target = tmp_path / "b.db"
    backup(api.container.db, target)
    blob = target.read_bytes() + manifest_path(target).read_bytes()
    raw_key = base64.urlsafe_b64decode(KEY)
    assert KEY.encode() not in blob and raw_key not in blob
    assert READ_PASSWORD.encode() not in blob  # the typed credential is only there as ciphertext


def test_backup_refuses_postgres_memory_and_an_existing_file(tmp_path):
    class Postgres:
        dialect = "postgresql"

    with pytest.raises(BackupError, match="pg_dump"):
        backup(Postgres(), tmp_path / "pg.db")  # type: ignore[arg-type]
    assert not (tmp_path / "pg.db").exists()

    with pytest.raises(BackupError, match="in-memory"):
        backup(Database("sqlite://"), tmp_path / "mem.db")

    api, _ = seeded(tmp_path)
    existing = tmp_path / "existing.db"
    existing.write_bytes(b"keep me")
    with pytest.raises(BackupError, match="already exists"):
        backup(api.container.db, existing)
    assert existing.read_bytes() == b"keep me" and not manifest_path(existing).exists()


def test_cli_backup(tmp_path, monkeypatch, capsys):
    api, url = seeded(tmp_path)
    monkeypatch.setattr(cli, "load_dotenv", lambda *a, **k: None)
    monkeypatch.setenv("DATABASE_URL", url)
    target = tmp_path / "cli-backup.db"
    assert cli.main(["backup", str(target)]) == 0
    out = capsys.readouterr().out
    manifest = json.loads(manifest_path(target).read_text(encoding="utf-8"))
    assert manifest["sha256"] in out and str(target) in out and "SECRETS_ENCRYPTION_KEY" in out
    assert cli.main(["backup", str(target)]) == 1  # never overwrites
    assert "already exists" in capsys.readouterr().err
