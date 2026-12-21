"""Database schema version and the customer a database belongs to (SPEC B6, A8).

A new, empty database is created at SCHEMA_VERSION with one schema_version row. An existing database is never
altered, migrated, emptied or deleted by the server: if its version is older (a database without the table, or
without a row, counts as version 0) or newer than SCHEMA_VERSION, startup stops with a message that says exactly
what to do. The upgrade statements for each step are listed in the README section README_SECTION.

The row also records the deployment's customer (DEPLOYMENT_CUSTOMER_ID): empty until the server first starts on the
database, which binds it. That id is used only by the startup check in api/container.py (A8).
"""

from sqlalchemy import inspect, select, text

from core.models.base import utcnow
from database.models import SchemaVersionRow

SCHEMA_VERSION = 5  # 1: schema_version (B6); 2: airflow_connection_credentials (B4, B5); 3: principal_grants (L5);
#                    4: password_must_change (Part O, one-time passwords); 5: airflow_connections.platform (Z3.2)
SCHEMA_TABLE = SchemaVersionRow.__tablename__
README_SECTION = "Database schema versions"


class SchemaVersionError(RuntimeError):
    """The database's schema version does not match this build. The message says what to do."""


def database_label(url: str) -> str:
    """The database without any credential: backend, host, port and name (or the SQLite file)."""
    from sqlalchemy.engine import make_url

    from database.repository import engine_url

    try:
        parsed = make_url(engine_url(url))
    except Exception:  # noqa: BLE001 - never echo an unparseable URL, it may hold a password
        return "(unparseable DATABASE_URL)"
    backend = parsed.get_backend_name()
    if backend == "sqlite":
        return f"sqlite:///{parsed.database or ':memory:'}"
    port = f":{parsed.port}" if parsed.port else ""
    return f"{backend}://{parsed.host or ''}{port}/{parsed.database or ''}"


def has_tables(engine) -> bool:
    with engine.connect() as conn:
        return bool(inspect(conn).get_table_names())


def initialise_new(engine) -> None:
    """Record the version of a database that was just created (empty customer: bound at first server start)."""
    with engine.begin() as conn:
        conn.execute(SchemaVersionRow.__table__.insert().values(
            id=1, version=SCHEMA_VERSION, customer_id="", created_at=utcnow().isoformat()))


def schema_state(db) -> tuple[int, str]:
    """(version, customer id) as recorded; (0, "") for a database without the table or without its row."""
    with db.engine.connect() as conn:
        if SCHEMA_TABLE not in inspect(conn).get_table_names():
            return 0, ""
        row = conn.execute(select(SchemaVersionRow.version, SchemaVersionRow.customer_id)
                           .where(SchemaVersionRow.id == 1)).first()
    return (int(row[0]), row[1] or "") if row else (0, "")


def require_current(db, label: str) -> tuple[int, str]:
    """Raise SchemaVersionError unless the database is at SCHEMA_VERSION. ``label`` names the database without
    credentials. Nothing is written here or on refusal."""
    version, customer = schema_state(db)
    if version < SCHEMA_VERSION:
        raise SchemaVersionError(
            f"the database {label} has schema version {version}; this build needs version {SCHEMA_VERSION}. "
            "Nothing was changed. To continue, either start with a new, empty database (the old one is kept and "
            "nothing in it is migrated), or apply the statements for each step in the README section "
            f"\"{README_SECTION}\" (from version {version} to {SCHEMA_VERSION}) and start again.")
    if version > SCHEMA_VERSION:
        raise SchemaVersionError(
            f"the database {label} has schema version {version}, newer than this build's version "
            f"{SCHEMA_VERSION}. Nothing was changed. Run the matching newer build of the agent.")
    return version, customer


def bind_customer(db, customer_id: str) -> None:
    """Record the customer of a database whose row has none yet (first start). Never overwrites a bound id."""
    with db.engine.begin() as conn:
        conn.execute(text(f"UPDATE {SCHEMA_TABLE} SET customer_id = :c WHERE id = 1 AND customer_id = ''"),
                     {"c": customer_id})
