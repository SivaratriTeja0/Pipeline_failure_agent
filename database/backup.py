"""Backup (SPEC Part X): python -m api.cli backup <file>.

SQLite only: a consistent copy through SQLite's online backup API, and <file>.manifest.json beside it with the
schema version, the customer (DEPLOYMENT_CUSTOMER_ID as recorded in the database), the time, each table's row count
and the file's SHA-256. PostgreSQL is refused with the README's pg_dump command. An existing file is never
overwritten. Credentials stay encrypted in the copy, and SECRETS_ENCRYPTION_KEY (an environment value, never stored
in the database) is in neither file, so a backup is useless without it.
"""

import hashlib
import json
import sqlite3
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from core.models.base import utcnow
from database.repository import Database
from database.schema import SchemaVersionError, database_label, require_current
from database.transfer import table_counts

FORMAT = "triage-backup/1"
PG_DUMP_HINT = ("PostgreSQL databases are backed up with pg_dump (README \"Data lifecycle\"): "
                "pg_dump --format=custom --file=<file> <database>")


class BackupError(RuntimeError):
    """The backup was refused or failed; no file is left behind."""


def manifest_path(path: Path) -> Path:
    return Path(f"{path}.manifest.json")


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def backup(db: Database, path: Path, *, clock: Callable[[], datetime] = utcnow) -> dict[str, Any]:
    if db.dialect != "sqlite":
        raise BackupError(PG_DUMP_HINT)
    source = db.engine.url.database
    if not source or source == ":memory:":
        raise BackupError("the database is in-memory: there is nothing on disk to back up")
    path = Path(path)
    if path.exists() or manifest_path(path).exists():
        raise BackupError(f"{path} already exists; a backup never overwrites a file")
    try:
        version, customer = require_current(db, database_label(str(db.engine.url)))
    except SchemaVersionError as exc:
        raise BackupError(str(exc)) from exc
    raw = db.engine.raw_connection()
    try:
        with sqlite3.connect(path) as target:
            raw.driver_connection.backup(target)  # SQLite's online backup: one consistent snapshot
        target.close()
    except Exception as exc:  # never leave a partial copy behind
        path.unlink(missing_ok=True)
        raise BackupError(f"backup failed: {type(exc).__name__}") from exc
    finally:
        raw.close()
    copy = Database(f"sqlite:///{path.as_posix()}")
    try:
        tables = table_counts(copy)
    finally:
        copy.engine.dispose()
    manifest = {"format": FORMAT, "schema_version": version, "customer_id": customer,
                "created_at": clock().isoformat(), "tables": tables, "sha256": sha256_of(path)}
    manifest_path(path).write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    return manifest
