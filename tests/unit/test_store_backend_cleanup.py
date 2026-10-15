"""TEST_STORE cleanup (tests/store_backend.py): engines are disposed after every test, but Postgres schemas are kept
until the session ends, because a module-scoped fixture's database must outlive the test that created it.

Found in the first Postgres run (2026-10-15): schemas were dropped after each test, so test_api_auth_matrix.py's
module-scoped API lost its database after its first test and every later request failed closed with 503."""

from tests import store_backend


class FakeEngine:
    def __init__(self) -> None:
        self.disposed = 0

    def dispose(self) -> None:
        self.disposed += 1


class FakeDatabase:
    def __init__(self) -> None:
        self.engine = FakeEngine()


def test_after_test_disposes_engines_but_keeps_schemas(monkeypatch):
    monkeypatch.setattr(store_backend, "_databases", [])
    monkeypatch.setattr(store_backend, "_schemas", ["triage_suite_kept"])
    dropped: list[str] = []
    monkeypatch.setattr(store_backend, "_drop_schemas", lambda: dropped.extend(store_backend._schemas))
    db = FakeDatabase()
    store_backend.track(db)

    store_backend.after_test()

    assert db.engine.disposed == 1 and store_backend._databases == []
    assert store_backend._schemas == ["triage_suite_kept"] and dropped == []  # still there for the next test


class RecordingAdmin:
    """Stands in for the admin engine: records one transaction per begin(); can fail one schema's drop."""

    def __init__(self, fail_on: str | None = None) -> None:
        self.transactions: list[list[str]] = []
        self.fail_on = fail_on
        self.disposed = False

    def begin(self):
        admin = self

        class Tx:
            def __enter__(self):
                admin.transactions.append([])
                return self

            def execute(self, statement):
                sql = str(statement)
                if admin.fail_on and admin.fail_on in sql:
                    raise RuntimeError("out of shared memory")
                admin.transactions[-1].append(sql)

            def __exit__(self, *exc):
                return False

        return Tx()

    def dispose(self) -> None:
        self.disposed = True


def test_each_schema_is_dropped_in_its_own_transaction_and_a_failure_is_reported_not_raised(monkeypatch, capsys):
    """Found in the second Postgres run: one transaction for ~1,800 drops exceeded max_locks_per_transaction, and the
    exception replaced pytest's summary although every test had passed."""
    import sqlalchemy

    admin = RecordingAdmin(fail_on="triage_suite_b")
    monkeypatch.setattr(sqlalchemy, "create_engine", lambda *a, **k: admin)
    monkeypatch.setattr(store_backend, "PG_URL", "postgresql://u@localhost:55432/test_x")
    monkeypatch.setattr(store_backend, "_schemas", ["triage_suite_a", "triage_suite_b", "triage_suite_c"])

    left = store_backend._drop_schemas()

    assert [len(t) for t in admin.transactions] == [1, 0, 1]  # one transaction per schema
    assert left == ["triage_suite_b (RuntimeError)"] and store_backend._schemas == [] and admin.disposed
    assert "WARNING: 1 test schema(s) were not dropped" in capsys.readouterr().err


def test_schemas_are_dropped_at_session_end(monkeypatch):
    monkeypatch.setattr(store_backend, "_databases", [])
    monkeypatch.setattr(store_backend, "_schemas", ["triage_suite_a", "triage_suite_b"])
    monkeypatch.setattr(store_backend, "_tmpdir", None)
    dropped: list[str] = []
    monkeypatch.setattr(store_backend, "_drop_schemas", lambda: dropped.extend(store_backend._schemas))

    store_backend.after_session()

    assert dropped == ["triage_suite_a", "triage_suite_b"]
