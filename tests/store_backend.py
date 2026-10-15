"""Which store the suite runs against: TEST_STORE=memory (default) | sqlite | postgres.

- memory: today's behaviour. The healing harness uses InMemoryHealingStore; API tests use in-memory SQLite.
- sqlite: every harness and API built by the helpers gets a fresh SQLite *file* (a real on-disk database).
- postgres: every harness and API gets a fresh schema in the database named by TEST_POSTGRES_URL (a throwaway
  database; its value is never printed). Schemas are dropped and engines disposed after each test.

Tests that pin their own DATABASE_URL, or ask for a specific store (``build(sql=True/False)``), keep it.
"""

import os
import shutil
import sys
import tempfile
import uuid
from typing import Any
from urllib.parse import quote

STORES = ("memory", "sqlite", "postgres")
STORE = os.environ.get("TEST_STORE", "memory").strip().lower() or "memory"
if STORE not in STORES:
    raise RuntimeError(f"TEST_STORE must be one of {STORES}, not {STORE!r}")
PG_URL = os.environ.get("TEST_POSTGRES_URL", "")
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def postgres_url_problem(url: str) -> str | None:
    """Why ``url`` must not be used by the tests, or None. The suite creates and drops schemas, so it runs only
    against a local throwaway database: the host must be localhost (or 127.0.0.1 / ::1) and the database name must
    start with ``test_``. The URL itself (it holds a password) is never part of the message."""
    from sqlalchemy.engine import make_url

    from database.repository import engine_url

    try:
        parsed = make_url(engine_url(url))
    except Exception as exc:  # noqa: BLE001 - any unparseable URL is refused
        return f"TEST_POSTGRES_URL is not a valid database URL ({type(exc).__name__})"
    if not parsed.get_backend_name().startswith("postgresql"):
        return f"TEST_POSTGRES_URL must be a PostgreSQL URL, not {parsed.get_backend_name()}"
    if (parsed.host or "").lower() not in LOCAL_HOSTS:
        return f"TEST_POSTGRES_URL must point at localhost, not host {parsed.host!r}"
    if not (parsed.database or "").startswith("test_"):
        return f"TEST_POSTGRES_URL's database name must start with test_, not {parsed.database!r}"
    return None

_tmpdir: str | None = None
_databases: list[Any] = []   # Database objects created during the current test (sqlite/postgres runs)
_schemas: list[str] = []     # Postgres schemas created during the current test


def database_url() -> str:
    """A fresh database URL for one API or harness, per TEST_STORE."""
    global _tmpdir
    if STORE == "memory":
        return "sqlite://"
    if STORE == "sqlite":
        if _tmpdir is None:
            _tmpdir = tempfile.mkdtemp(prefix="triage-test-sqlite-")
        return f"sqlite:///{os.path.join(_tmpdir, uuid.uuid4().hex[:12] + '.db').replace(os.sep, '/')}"
    from sqlalchemy import create_engine, text

    from database.repository import engine_url

    schema = f"triage_suite_{uuid.uuid4().hex[:12]}"
    admin = create_engine(engine_url(PG_URL))
    try:
        with admin.begin() as conn:
            conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    finally:
        admin.dispose()
    _schemas.append(schema)
    separator = "&" if "?" in PG_URL else "?"
    return f"{PG_URL}{separator}options={quote(f'-csearch_path={schema}')}"


def healing_store(clock: Any) -> tuple[Any, Any]:
    """(store, audit) for the healing harness when a test does not ask for a specific store."""
    from actions.store import InMemoryHealingStore
    from core.remediation.audit import AuditLog

    if STORE == "memory":
        return InMemoryHealingStore(), AuditLog(clock=clock)
    from database.repository import Database, SqlAuditStore, SqlHealingStore

    db = Database(database_url())
    return SqlHealingStore(db), AuditLog(SqlAuditStore(db), clock=clock)


def track(database: Any) -> None:
    _databases.append(database)


def after_test() -> None:
    """Dispose the engines created so far, so idle connections never pile up across tests. A disposed engine
    reconnects on next use, so a module-scoped API keeps working. Schemas are kept until the session ends: a
    module-scoped fixture's schema must outlive the test that created it."""
    while _databases:
        try:
            _databases.pop().engine.dispose()
        except Exception:  # noqa: BLE001 - cleanup must not mask the test's own result
            pass


def _drop_schemas() -> list[str]:
    """Drop each schema in its own transaction: one transaction for all of them (about 1,800 in a full run) exceeds
    PostgreSQL's lock table (max_locks_per_transaction). A schema that cannot be dropped is reported, not raised:
    cleanup must never replace the test results. Returns the schemas left behind."""
    if not _schemas:
        return []
    from sqlalchemy import create_engine, text

    from database.repository import engine_url

    left: list[str] = []
    admin = create_engine(engine_url(PG_URL))
    try:
        while _schemas:
            schema = _schemas.pop()
            try:
                with admin.begin() as conn:
                    conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            except Exception as exc:  # noqa: BLE001 - reported below
                left.append(f"{schema} ({type(exc).__name__})")
    finally:
        admin.dispose()
    if left:
        sys.stderr.write(f"\nWARNING: {len(left)} test schema(s) were not dropped: {', '.join(left[:5])}"
                         f"{' ...' if len(left) > 5 else ''}\n")
    return left


def after_session() -> None:
    after_test()
    _drop_schemas()
    if _tmpdir is not None:
        shutil.rmtree(_tmpdir, ignore_errors=True)
