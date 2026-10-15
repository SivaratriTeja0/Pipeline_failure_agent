"""Database portability: SQLite -> another database copy (verbatim, audit chain intact, empty target only),
and the full hero path on PostgreSQL when TEST_POSTGRES_URL is set.

The PostgreSQL test runs inside a throwaway schema (created and dropped by the test), so it never touches
tables in the schema your real DATABASE_URL uses.
"""

import uuid
from urllib.parse import quote

import pytest

from core.remediation.audit import verify_audit_chain
from database.repository import Database, SqlAuditStore, engine_url, redacted
from database.transfer import TransferError, copy_database, table_counts
from tests.api_helpers import build_api


def seeded_api():
    api = build_api()
    incident_id, view = api.hero_plan()
    response = api.post(f"/remediation/{view['plan']['remediation_id']}/approve", json=api.approval_body(view))
    assert response.status_code == 200, response.text
    return api, incident_id


def test_postgres_urls_use_psycopg3_and_passwords_are_redacted():
    assert engine_url("postgresql://u:p@localhost:5432/triage") == "postgresql+psycopg://u:p@localhost:5432/triage"
    assert engine_url("postgres://u:p@h/db") == "postgresql+psycopg://u:p@h/db"
    assert engine_url("postgresql+psycopg://u:p@h/db") == "postgresql+psycopg://u:p@h/db"
    assert engine_url("sqlite:///./triage.db") == "sqlite:///./triage.db"
    assert "s3cret" not in redacted("postgresql://u:s3cret@h/db")


def test_copy_is_verbatim_keeps_the_audit_chain_and_refuses_a_non_empty_target(tmp_path):
    api, incident_id = seeded_api()
    source = api.container.db
    target = Database(f"sqlite:///{(tmp_path / 'copy.db').as_posix()}")
    result = copy_database(source, target)
    assert result.rows == table_counts(source) and result.rows["audit_events"] > 10
    copied_events = SqlAuditStore(target).all()
    assert copied_events == SqlAuditStore(source).all()
    assert verify_audit_chain(copied_events).valid
    with pytest.raises(TransferError, match="not empty"):
        copy_database(source, target)


def test_copy_refuses_an_empty_source(tmp_path):
    empty = Database(f"sqlite:///{(tmp_path / 'empty.db').as_posix()}")
    with pytest.raises(TransferError, match="no rows"):
        copy_database(empty, Database(f"sqlite:///{(tmp_path / 'target.db').as_posix()}"))


from tests.store_backend import PG_URL  # noqa: E402 - checked at session start (localhost, database test_*)


@pytest.fixture
def pg_schema_url():
    if not PG_URL:
        pytest.skip("set TEST_POSTGRES_URL to run against PostgreSQL")
    from sqlalchemy import create_engine, text

    schema = f"triage_test_{uuid.uuid4().hex[:10]}"
    admin = create_engine(engine_url(PG_URL))  # creates no tables in the default schema
    with admin.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    separator = "&" if "?" in PG_URL else "?"
    try:
        yield f"{PG_URL}{separator}options={quote(f'-csearch_path={schema}')}"
    finally:
        with admin.begin() as conn:
            conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


def test_hero_path_and_write_ahead_on_postgres(pg_schema_url):
    api = build_api(env={"DATABASE_URL": pg_schema_url})
    assert api.container.db.dialect == "postgresql"
    incident_id, view = api.hero_plan()
    rid = view["plan"]["remediation_id"]
    assert api.post(f"/remediation/{rid}/approve", json=api.approval_body(view)).status_code == 200
    plan = api.get(f"/remediation/{rid}").json()["plan"]
    assert plan["execution_status"] == "NOT_EXECUTED" and plan["executed"] is False  # DRY_RUN
    assert api.get("/audit/verify").json()["valid"] is True
    # the compare-and-set refuses a second write-ahead for the same plan
    store = api.container.store
    assert store.write_ahead(rid, expected_hash="x", approval_ids=["a"], action_execution_id="e",
                             idempotency_key="k", now=api.clock()) is None
    long_key = "pipeline:" + "p" * 240  # audit keys longer than an incident id fit
    api.container.audit.record(incident_id=long_key, actor="SYSTEM",
                               event_type=api.container.audit_store.all()[0].event_type, payload={})
    assert verify_audit_chain(api.container.audit_store.all()).valid


def test_copy_sqlite_into_postgres(pg_schema_url):
    api, _ = seeded_api()
    target = Database(pg_schema_url)
    result = copy_database(api.container.db, target)
    assert result.total == sum(table_counts(api.container.db).values())
    assert verify_audit_chain(SqlAuditStore(target).all()).valid
    target.engine.dispose()
