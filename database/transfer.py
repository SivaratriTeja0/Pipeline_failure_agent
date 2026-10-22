"""Copy every table from one database to another (e.g. the SQLite triage.db into PostgreSQL).

Rows are copied verbatim in foreign-key order inside one target transaction, so the audit hash chain,
plan hashes, approval records, token hashes and password hashes arrive unchanged. The target must be
empty: copying never merges into or overwrites existing data.

SPEC B6/A8: both databases must be at this build's schema version. The schema_version row is not copied (the new
target has its own); the target is bound to the source's customer, so the copy serves the same deployment.
"""

from pydantic import BaseModel
from sqlalchemy import func, insert, select

from database.models import Base
from database.repository import Database
from database.schema import SCHEMA_TABLE, SchemaVersionError, bind_customer, require_current


class TransferError(RuntimeError):
    """The copy was refused or failed; the target is left as it was."""


class TransferResult(BaseModel):
    rows: dict[str, int]

    @property
    def total(self) -> int:
        return sum(self.rows.values())


def _data_tables():
    return [t for t in Base.metadata.sorted_tables if t.name != SCHEMA_TABLE]


def table_counts(db: Database) -> dict[str, int]:
    with db.engine.connect() as conn:
        return {t.name: conn.execute(select(func.count()).select_from(t)).scalar_one() for t in _data_tables()}


def copy_database(source: Database, target: Database, *, batch_size: int = 500) -> TransferResult:
    try:
        _, customer = require_current(source, "(source)")
        require_current(target, "(DATABASE_URL)")
    except SchemaVersionError as exc:
        raise TransferError(str(exc)) from exc
    if not any(table_counts(source).values()):
        raise TransferError("source database has no rows (check the --from path)")
    occupied = {name: n for name, n in table_counts(target).items() if n}
    if occupied:
        raise TransferError(f"target database is not empty ({occupied}); refusing to merge or overwrite")
    copied: dict[str, int] = {}
    try:
        with source.engine.connect() as src, target.engine.begin() as dst:
            for table in _data_tables():  # parents before children (foreign keys)
                order = list(table.primary_key.columns)
                rows = src.execution_options(stream_results=True).execute(select(table).order_by(*order)).mappings()
                copied[table.name] = 0
                while batch := rows.fetchmany(batch_size):
                    dst.execute(insert(table), [dict(row) for row in batch])
                    copied[table.name] += len(batch)
    except Exception as exc:  # the target transaction rolled back; name the cause without echoing row data
        raise TransferError(f"copy failed at table {next(reversed(copied), '?')!r} and was rolled back: "
                            f"{type(exc).__name__}") from exc
    after = table_counts(target)
    mismatched = {name: (n, after.get(name)) for name, n in copied.items() if after.get(name) != n}
    if mismatched:
        raise TransferError(f"row counts differ after copy: {mismatched}")
    if customer:
        bind_customer(target, customer)
    return TransferResult(rows=copied)
