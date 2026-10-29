"""Backup and restore (SPEC Part X): python -m api.cli backup <file> | restore <file>.

SQLite only: a consistent copy through SQLite's online backup API, and <file>.manifest.json beside it with the
schema version, the customer (DEPLOYMENT_CUSTOMER_ID as recorded in the database), the time, each table's row count
and the file's SHA-256. PostgreSQL is refused with the README's pg_dump command. An existing file is never
overwritten. Credentials stay encrypted in the copy, and SECRETS_ENCRYPTION_KEY (an environment value, never stored
in the database) is in neither file, so a backup is useless without it.

Restore copies a backup into DATABASE_URL (SQLite or PostgreSQL) with the copy-into-an-empty-database code
(database/transfer.py). It is refused, with the target unchanged, when the file or its manifest is missing, the
file's SHA-256 differs from the manifest's, the schema version is not this build's, the customer differs from the
server's DEPLOYMENT_CUSTOMER_ID (in the manifest, in the file, or already bound to the target), or the target is not
empty. Afterwards the restored audit chain is verified and reported. It never merges.
"""

import hashlib
import json
import sqlite3
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from core.models.base import utcnow
from core.remediation.audit import ChainVerification, verify_audit_chain
from database.repository import Database, SqlAuditStore
from database.schema import SCHEMA_VERSION, SchemaVersionError, database_label, require_current, schema_state
from database.transfer import TransferError, copy_database, table_counts

FORMAT = "triage-backup/1"
PG_DUMP_HINT = ("PostgreSQL databases are backed up with pg_dump (README \"Data lifecycle\"): "
                "pg_dump --format=custom --file=<file> <database>")


class BackupError(RuntimeError):
    """The backup was refused or failed; no file is left behind."""


class RestoreError(RuntimeError):
    """The restore was refused or failed; the target is left as it was."""


class RestoreResult(BaseModel):
    rows: dict[str, int]
    chain: ChainVerification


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


def _manifest(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise RestoreError(f"backup file {path} not found")
    if not manifest_path(path).is_file():
        raise RestoreError(f"the manifest {manifest_path(path)} was not found; a backup is restored only with its "
                           "manifest")
    try:
        manifest = json.loads(manifest_path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RestoreError(f"the manifest {manifest_path(path)} cannot be read ({type(exc).__name__})") from exc
    if not isinstance(manifest, dict) or manifest.get("format") != FORMAT:
        raise RestoreError(f"the manifest is not a {FORMAT} manifest")
    if sha256_of(path) != manifest.get("sha256"):
        raise RestoreError("the backup file's SHA-256 does not match its manifest: the file was changed or is "
                           "incomplete. Nothing was restored.")
    return manifest


def restore(target: Database, path: Path, *, customer_id: str) -> RestoreResult:
    path = Path(path)
    manifest = _manifest(path)
    if manifest.get("schema_version") != SCHEMA_VERSION:
        raise RestoreError(f"the backup has schema version {manifest.get('schema_version')}; this build needs "
                           f"{SCHEMA_VERSION}. Restore it with the matching build (see the README section "
                           "\"Database schema versions\"). Nothing was restored.")
    if manifest.get("customer_id") != customer_id:
        raise RestoreError(f"the backup belongs to customer {manifest.get('customer_id')!r}, but this deployment is "
                           f"{customer_id!r} (DEPLOYMENT_CUSTOMER_ID). Nothing was restored.")
    source = Database(f"sqlite:///{path.as_posix()}")
    try:
        try:
            _, recorded = require_current(source, "(backup)")
        except SchemaVersionError as exc:
            raise RestoreError(f"refused: {exc}") from exc
        if recorded != customer_id:
            raise RestoreError(f"the backup file records customer {recorded!r}, not {customer_id!r} as its manifest "
                               "says. Nothing was restored.")
        bound = schema_state(target)[1]
        if bound and bound != customer_id:
            raise RestoreError(f"the target database belongs to customer {bound!r}, not {customer_id!r}. Nothing was "
                               "restored.")
        try:
            copied = copy_database(source, target)
        except TransferError as exc:
            raise RestoreError(str(exc)) from exc
    finally:
        source.engine.dispose()
    return RestoreResult(rows=copied.rows, chain=verify_audit_chain(SqlAuditStore(target).all()))
