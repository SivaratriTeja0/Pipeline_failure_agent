"""SPEC A8 (ownership) and B6 (database schema version), I25/I26 bullets:

- importing a DAG id already registered from another connection is refused with 409 and changes nothing;
- outside DEMO_MODE the server needs DEPLOYMENT_CUSTOMER_ID and refuses a database bound to another customer;
- a new database records its schema version and customer, and its audit chain starts with DEPLOYMENT_BOUND;
  a database upgraded with the README's statements gets DEPLOYMENT_BOUND appended, earlier events untouched;
- an older, a version-less and a newer database each stop startup with a message saying what to do, and the
  database (file, tables and rows) is unchanged afterwards: the server never alters or deletes anything;
- no authorization decision reads the customer id (only the startup check does).

Runs against the suite's store: a reopenable SQLite file on memory/sqlite runs, a fresh schema on postgres.
"""

import hashlib
import json
import re
from pathlib import Path

import pytest
from sqlalchemy import inspect, text

from api.container import AppContainer
from core.config import ConfigurationError, Settings
from core.models.enums import AuditEventType
from core.remediation.audit import AuditLog, verify_audit_chain
from database.repository import Database, SqlAuditStore
from tests import store_backend
from tests.api_helpers import build_api
from tests.integration.test_guided_fix import KEY

REPO = Path(__file__).resolve().parents[2]
ANSWERS = {t: {"writes": "upsert", "repeat_safe": "yes", "state": "none", "overlap": "not_allowed"}
           for t in ("extract", "load", "publish")}


def reopenable_url(tmp_path: Path) -> str:
    if store_backend.STORE == "postgres":
        return store_backend.database_url()
    return f"sqlite:///{(tmp_path / 'deployment.db').as_posix()}"


def server_env(url: str, **extra: str) -> dict[str, str]:
    return {"DEMO_MODE": "false", "AUTH_PROVIDER": "token", "DATABASE_URL": url, "ANTHROPIC_API_KEY": "",
            "OPENAI_API_KEY": "", "HEALING_ENABLED": "false", **extra}


def start(url: str, **extra: str) -> AppContainer:
    env = server_env(url, **extra)
    container = AppContainer(Settings.from_env(env), env)
    store_backend.track(container.db)
    return container


def snapshot(url: str, tmp_path: Path) -> dict:
    """Everything a refusal must leave unchanged: the file's bytes (SQLite), the tables, every row."""
    db = Database.__new__(Database)  # inspect without the Database constructor (which may create a new schema)
    from sqlalchemy import create_engine

    from database.repository import engine_url

    engine = create_engine(engine_url(url))
    try:
        with engine.connect() as conn:
            tables = sorted(inspect(conn).get_table_names())
            rows = {t: [list(map(str, r)) for r in conn.execute(text(f'SELECT * FROM "{t}"'))] for t in tables}
    finally:
        engine.dispose()
    del db
    state = {"tables": tables, "rows": rows}
    if url.startswith("sqlite:///"):
        state["sha256"] = hashlib.sha256(Path(url.removeprefix("sqlite:///")).read_bytes()).hexdigest()
    return state


def drop_version_table(url: str) -> None:
    db = Database(url)
    store_backend.track(db)
    with db.engine.begin() as conn:
        conn.execute(text("DROP TABLE schema_version"))
    db.engine.dispose()


def make_version_zero_with_history(url: str) -> list[dict]:
    """A database as it was before schema versions existed: current tables, an audit chain, no version table."""
    db = Database(url)
    store_backend.track(db)
    audit = AuditLog(SqlAuditStore(db))
    audit.record(incident_id="pipeline:sales_etl", actor="SYSTEM", event_type=AuditEventType.PIPELINE_REGISTERED,
                 payload={"healing_enabled": False})
    audit.record(incident_id="connection:conn-1", actor="SYSTEM", event_type=AuditEventType.AIRFLOW_CONNECTED,
                 payload={"name": "legacy"})
    before = [e.model_dump(mode="json") for e in SqlAuditStore(db).all()]
    with db.engine.begin() as conn:
        conn.execute(text("DROP TABLE schema_version"))
        conn.execute(text("DROP TABLE airflow_connection_credentials"))  # added in schema version 2
        conn.execute(text("DROP TABLE principal_grants"))  # added in schema version 3
        conn.execute(text("DROP TABLE password_must_change"))  # added in schema version 4
        conn.execute(text("ALTER TABLE airflow_connections DROP COLUMN platform"))  # added in schema version 5
    db.engine.dispose()
    return before


# ---------------------------------------------------------------- A8: import binds a pipeline to its connection


def connection(api, name: str) -> str:
    r = api.post("/airflow-connections", who="human-engineer", json={
        "name": name, "base_url": "http://fake-airflow", "environment": "development",
        "username": "reader", "password": "reader-password-example"})
    assert r.status_code == 201, r.text
    return r.json()["connection_id"]


def test_importing_a_dag_registered_from_another_connection_is_refused_and_changes_nothing():
    api = build_api(env={"SECRETS_ENCRYPTION_KEY": KEY})
    first = connection(api, "Staging Airflow")
    assert api.post(f"/airflow-connections/{first}/pipelines", who="human-engineer",
                    json={"pipeline_id": "sales_etl", "answers": ANSWERS}).status_code == 201
    declared = api.post("/pipelines/sales_etl/tasks/load/idempotency-declaration", who="human-engineer",
                        json={"same_final_state": True, "no_external_side_effects": True})
    assert declared.status_code == 201, declared.text
    before = api.get("/pipelines/sales_etl").json()
    second = connection(api, "Production Airflow")

    refused = api.post(f"/airflow-connections/{second}/pipelines", who="human-engineer",
                       json={"pipeline_id": "sales_etl", "answers": ANSWERS})
    assert refused.status_code == 409, refused.text
    assert first in refused.text and "another connection" in refused.text
    assert api.get("/pipelines/sales_etl").json() == before  # connection, policies, declarations unchanged
    assert [p["pipeline_id"] for p in api.get("/pipelines").json()].count("sales_etl") == 1

    again = api.post(f"/airflow-connections/{first}/pipelines", who="human-engineer",
                     json={"pipeline_id": "sales_etl", "answers": ANSWERS})
    assert again.status_code == 201, again.text  # re-importing from its own connection still works
    after = api.get("/pipelines/sales_etl").json()
    assert after["connection_id"] == first
    assert after["idempotency_declarations"].keys() == before["idempotency_declarations"].keys()


# ---------------------------------------------------------------- A8: the customer id at startup


def test_outside_demo_mode_startup_needs_a_deployment_customer_id(tmp_path):
    url = reopenable_url(tmp_path)
    with pytest.raises(ConfigurationError, match="DEPLOYMENT_CUSTOMER_ID"):
        start(url)


@pytest.mark.parametrize("bad", ["acme corp", "a" * 65, "../acme", "acme\n", "-acme", "acéme"])
def test_a_malformed_customer_id_is_refused(tmp_path, bad):
    with pytest.raises(ConfigurationError, match="DEPLOYMENT_CUSTOMER_ID"):
        start(reopenable_url(tmp_path), DEPLOYMENT_CUSTOMER_ID=bad)


def test_a_new_database_is_bound_to_the_customer_and_its_chain_starts_with_deployment_bound(tmp_path):
    from database.schema import SCHEMA_VERSION, schema_state

    url = reopenable_url(tmp_path)
    container = start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    assert schema_state(container.db) == (SCHEMA_VERSION, "acme")
    events = container.audit_store.all()
    assert events[0].event_type is AuditEventType.DEPLOYMENT_BOUND and events[0].seq == 1
    assert events[0].payload == {"customer_id": "acme", "schema_version": SCHEMA_VERSION}
    assert verify_audit_chain(events).valid
    restarted = start(url, DEPLOYMENT_CUSTOMER_ID="acme")  # a restart binds nothing twice
    assert [e.event_type for e in restarted.audit_store.all()].count(AuditEventType.DEPLOYMENT_BOUND) == 1


def test_a_database_bound_to_another_customer_is_refused_and_left_unchanged(tmp_path):
    url = reopenable_url(tmp_path)
    start(url, DEPLOYMENT_CUSTOMER_ID="acme").db.engine.dispose()
    before = snapshot(url, tmp_path)
    with pytest.raises(ConfigurationError) as err:
        start(url, DEPLOYMENT_CUSTOMER_ID="globex")
    message = str(err.value)
    assert "acme" in message and "globex" in message and "Nothing was changed" in message
    assert snapshot(url, tmp_path) == before


def test_a_demo_database_cannot_later_be_served_to_a_customer(tmp_path):
    url = reopenable_url(tmp_path)
    demo_env = {**server_env(url), "DEMO_MODE": "true", "AUTH_PROVIDER": "demo"}
    demo = AppContainer(Settings.from_env(demo_env), demo_env)
    store_backend.track(demo.db)
    demo.db.engine.dispose()
    with pytest.raises(ConfigurationError, match="demo"):
        start(url, DEPLOYMENT_CUSTOMER_ID="acme")


def test_no_authorization_decision_reads_the_customer_id():
    """A8: the id is checked once at startup and recorded; nothing else may use it to decide anything."""
    allowed = {"core/config.py", "api/container.py", "database/schema.py", "database/transfer.py",
               "database/models.py", "security/credential_refs.py", "api/cli.py",
               "database/backup.py"}  # Part X: the backup manifest records the id (and restore compares it)
    users = set()
    for folder in ("api", "actions", "agent", "core", "database", "security", "tools", "frontend", "notifications"):
        for path in (REPO / folder).rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            # the setting, and the function that reads the id recorded in the database (security/pii.py's
            # customer_id pattern masks customer ids found in logs and is unrelated)
            if re.search(r"deployment_customer_id|DEPLOYMENT_CUSTOMER_ID|schema_state\(", source):
                users.add(path.relative_to(REPO).as_posix())
    assert users <= allowed, users - allowed


# ---------------------------------------------------------------- B6: schema versions


def test_a_database_without_the_version_table_is_refused_with_what_to_do_and_left_unchanged(tmp_path):
    url = reopenable_url(tmp_path)
    make_version_zero_with_history(url)
    before = snapshot(url, tmp_path)
    with pytest.raises(ConfigurationError) as err:
        start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    message = str(err.value)
    from database.schema import README_SECTION, SCHEMA_VERSION

    assert "schema version 0" in message and f"needs version {SCHEMA_VERSION}" in message
    assert "Nothing was changed" in message and "new, empty database" in message and README_SECTION in message
    assert "password" not in message.lower() and "@" not in message  # the URL is shown without credentials
    assert snapshot(url, tmp_path) == before


def test_a_version_table_without_a_row_counts_as_version_zero(tmp_path):
    url = reopenable_url(tmp_path)
    db = Database(url)
    store_backend.track(db)
    with db.engine.begin() as conn:
        conn.execute(text("DELETE FROM schema_version"))
    db.engine.dispose()
    before = snapshot(url, tmp_path)
    with pytest.raises(ConfigurationError, match="schema version 0"):
        start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    assert snapshot(url, tmp_path) == before


def test_a_newer_database_is_refused_and_left_unchanged(tmp_path):
    from database.schema import SCHEMA_VERSION

    url = reopenable_url(tmp_path)
    db = Database(url)
    store_backend.track(db)
    with db.engine.begin() as conn:
        conn.execute(text("UPDATE schema_version SET version = :v"), {"v": SCHEMA_VERSION + 1})
    db.engine.dispose()
    before = snapshot(url, tmp_path)
    with pytest.raises(ConfigurationError) as err:
        start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    assert f"schema version {SCHEMA_VERSION + 1}" in str(err.value) and "newer" in str(err.value)
    assert "Nothing was changed" in str(err.value)
    assert snapshot(url, tmp_path) == before


def readme_upgrade_statements(from_version: int, customer_id: str) -> list[str]:
    from database.schema import README_SECTION

    readme = (REPO / "README.md").read_text(encoding="utf-8")
    section = readme.split(f"## {README_SECTION}", 1)[1].split("\n## ", 1)[0]
    block = re.search(rf"From version {from_version} to {from_version + 1}.*?```sql\n(.*?)```", section, re.S)
    assert block, f"README has no SQL block from version {from_version}"
    sql = block.group(1).replace("<DEPLOYMENT_CUSTOMER_ID>", customer_id)
    sql = sql.replace("<NOW>", "2026-10-21T00:00:00+00:00")
    return [s.strip() for s in sql.split(";") if s.strip() and not s.strip().startswith("--")]


def test_the_readme_statements_upgrade_a_version_zero_database_and_deployment_bound_is_appended(tmp_path):
    from database.schema import SCHEMA_VERSION

    url = reopenable_url(tmp_path)
    before = make_version_zero_with_history(url)
    db = Database(url)  # an existing database: opened as it is, nothing created
    store_backend.track(db)
    with db.engine.begin() as conn:
        for step in range(SCHEMA_VERSION):  # every step, in order
            for statement in readme_upgrade_statements(step, "acme"):
                conn.execute(text(statement))
    db.engine.dispose()

    container = start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    events = [e.model_dump(mode="json") for e in container.audit_store.all()]
    assert events[: len(before)] == before  # earlier events are never rewritten
    assert events[len(before)]["event_type"] == "DEPLOYMENT_BOUND" and len(events) == len(before) + 1
    assert verify_audit_chain(container.audit_store.all()).valid


def test_a_version_1_database_is_refused_and_the_readme_steps_upgrade_it(tmp_path):
    """Schema version 2 added the connections' credential versions and write-access checks (SPEC B4)."""
    from database.schema import SCHEMA_VERSION

    url = reopenable_url(tmp_path)
    make_version_zero_with_history(url)
    db = Database(url)
    store_backend.track(db)
    with db.engine.begin() as conn:
        for statement in readme_upgrade_statements(0, "acme"):
            conn.execute(text(statement))
    db.engine.dispose()
    before = snapshot(url, tmp_path)
    with pytest.raises(ConfigurationError) as err:
        start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    assert "schema version 1" in str(err.value) and f"needs version {SCHEMA_VERSION}" in str(err.value)
    assert snapshot(url, tmp_path) == before
    db = Database(url)
    store_backend.track(db)
    with db.engine.begin() as conn:
        for step in range(1, SCHEMA_VERSION):  # 1 -> 2, then any later steps
            for statement in readme_upgrade_statements(step, "acme"):
                conn.execute(text(statement))
    db.engine.dispose()
    container = start(url, DEPLOYMENT_CUSTOMER_ID="acme")
    assert container.connections.repo.credential_state("conn-000000000001").credential_version == 0


def test_opening_an_existing_database_never_creates_tables(tmp_path):
    url = reopenable_url(tmp_path)
    make_version_zero_with_history(url)
    db = Database(url)
    store_backend.track(db)
    with db.engine.connect() as conn:
        assert "schema_version" not in inspect(conn).get_table_names()
    db.engine.dispose()


# ---------------------------------------------------------------- the CLI


@pytest.fixture
def cli(monkeypatch):
    from api import cli as module

    monkeypatch.setattr(module, "load_dotenv", lambda *a, **k: None)  # never the developer's .env
    for name in ("DEPLOYMENT_CUSTOMER_ID", "DEMO_MODE"):
        monkeypatch.delenv(name, raising=False)
    return module


def test_db_check_reports_an_old_schema_and_changes_nothing(tmp_path, monkeypatch, cli, capsys):
    url = reopenable_url(tmp_path)
    make_version_zero_with_history(url)
    before = snapshot(url, tmp_path)
    monkeypatch.setenv("DATABASE_URL", url)
    assert cli.main(["db-check"]) == 1
    out = capsys.readouterr()
    assert "schema version 0" in out.err and "Nothing was changed" in out.err
    assert snapshot(url, tmp_path) == before


def test_cli_principal_commands_refuse_an_old_schema_and_change_nothing(tmp_path, monkeypatch, cli, capsys):
    url = reopenable_url(tmp_path)
    make_version_zero_with_history(url)
    before = snapshot(url, tmp_path)
    monkeypatch.setenv("DATABASE_URL", url)
    assert cli.main(["create-principal", "--id", "alice", "--type", "HUMAN", "--roles", "ENGINEER"]) == 1
    assert "schema version 0" in capsys.readouterr().err
    assert snapshot(url, tmp_path) == before


def test_copy_db_binds_the_copy_to_the_source_customer(tmp_path, monkeypatch, cli):
    from database.schema import SCHEMA_VERSION, schema_state

    source_url = f"sqlite:///{(tmp_path / 'source.db').as_posix()}"
    source = start(source_url, DEPLOYMENT_CUSTOMER_ID="acme")
    source.db.engine.dispose()
    target_url = reopenable_url(tmp_path)
    monkeypatch.setenv("DATABASE_URL", target_url)
    assert cli.main(["copy-db", "--from", source_url]) == 0
    target = Database(target_url)
    store_backend.track(target)
    assert schema_state(target) == (SCHEMA_VERSION, "acme")
    with target.engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM schema_version")).scalar_one() == 1
    started = start(target_url, DEPLOYMENT_CUSTOMER_ID="acme")  # the copy serves the same customer
    kinds = [e.event_type for e in started.audit_store.all()]
    assert kinds.count(AuditEventType.DEPLOYMENT_BOUND) == 1


def test_copy_db_refuses_an_outdated_source(tmp_path, monkeypatch, cli, capsys):
    source_url = f"sqlite:///{(tmp_path / 'old.db').as_posix()}"
    make_version_zero_with_history(source_url)
    monkeypatch.setenv("DATABASE_URL", reopenable_url(tmp_path))
    assert cli.main(["copy-db", "--from", source_url]) == 1
    assert "schema version 0" in capsys.readouterr().err


# ---------------------------------------------------------------- the README says it in the same words


def test_the_readme_states_role_only_separation_and_the_operator_limit():
    readme = " ".join((REPO / "README.md").read_text(encoding="utf-8").split())  # the same words, any line wrap
    assert ("Within one deployment, users are separated only by role (VIEWER, ENGINEER, APPROVER, ADMIN), not by "
            "ownership") in readme
    assert ("an operator of a self-hosted deployment with CLI access can give themselves the APPROVER role and add "
            "themselves to approver_ids: that is audited and visible to the customer's admin, but not prevented"
            ) in readme
    assert "DEPLOYMENT_CUSTOMER_ID" in readme
    json.dumps(readme_upgrade_statements(0, "acme"))  # the documented statements parse
    json.dumps(readme_upgrade_statements(1, "acme"))
    json.dumps(readme_upgrade_statements(2, "acme"))


def test_no_test_can_open_the_repositorys_own_database():
    """tests/conftest.py: a test that forgets DATABASE_URL would open the developer's triage.db (the default)."""
    from tests.conftest import DeveloperDatabaseInTest

    path = REPO / "triage.db"
    stamp = path.stat().st_mtime_ns if path.exists() else None
    for url in (f"sqlite:///{path.as_posix()}", "sqlite:///./triage.db"):
        with pytest.raises(DeveloperDatabaseInTest):
            Database(url)
    assert (path.stat().st_mtime_ns if path.exists() else None) == stamp
