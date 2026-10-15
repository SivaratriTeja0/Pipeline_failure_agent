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


def test_schemas_are_dropped_at_session_end(monkeypatch):
    monkeypatch.setattr(store_backend, "_databases", [])
    monkeypatch.setattr(store_backend, "_schemas", ["triage_suite_a", "triage_suite_b"])
    monkeypatch.setattr(store_backend, "_tmpdir", None)
    dropped: list[str] = []
    monkeypatch.setattr(store_backend, "_drop_schemas", lambda: dropped.extend(store_backend._schemas))

    store_backend.after_session()

    assert dropped == ["triage_suite_a", "triage_suite_b"]
