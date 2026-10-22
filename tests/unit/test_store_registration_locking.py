"""I22 store methods cannot deadlock (save_registration, current_registration, effective_registration).

Every check runs in worker threads with a hard join deadline, so a deadlock fails the test instead of hanging the
suite. Covered: the in-memory store's lock is re-entrant (a registration read while that lock is already held), many
threads mixing the new methods with write-ahead and incident saves on the in-memory and SQLite-file stores, and the
API's global lock (registration save runs the void hook under it while other requests read the Solution card).
"""

import threading
from datetime import timedelta

import pytest

from actions.store import IncidentRecord, InMemoryHealingStore
from core.models.enums import ApprovalDecision, ApprovalStatus, IncidentState, Role
from core.models.remediation import ApprovalRecord, compute_plan_hash
from demo.scenarios.registrations import SALES_ETL
from tests.factories import T0, automatable_plan

DEADLINE = 30.0


def run_threads(work, count: int = 12) -> list[BaseException]:
    errors: list[BaseException] = []
    barrier = threading.Barrier(count)

    def wrapped(i: int) -> None:
        try:
            barrier.wait(timeout=DEADLINE)
            work(i)
        except BaseException as exc:  # noqa: BLE001 - reported to the test
            errors.append(exc)

    threads = [threading.Thread(target=wrapped, args=(i,), daemon=True) for i in range(count)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=DEADLINE)
    stuck = [t.name for t in threads if t.is_alive()]
    assert not stuck, f"deadlock: {len(stuck)} thread(s) still running after {DEADLINE}s"
    return errors


def incident(store) -> IncidentRecord:
    from core.models.events import PipelineFailureEvent
    from tests.healing_helpers import HERO_RUN

    event = PipelineFailureEvent(event_id="ev-1", platform="airflow", pipeline_id="sales_etl", task_id="load",
                                 execution_id=HERO_RUN, status="failed")
    record = IncidentRecord(incident_id="inc-1", event=event, registration=SALES_ETL, state=IncidentState.DETECTED)
    store.save_incident(record)
    return record


def sqlite_file_store(tmp_path):
    from database.repository import Database, SqlHealingStore

    return SqlHealingStore(Database(f"sqlite:///{(tmp_path / 'lock.db').as_posix()}"))


def test_registration_read_while_the_in_memory_store_lock_is_held_does_not_deadlock():
    store = InMemoryHealingStore()
    store.save_registration(SALES_ETL)
    record = incident(store)
    done = threading.Event()

    def nested() -> None:
        with store._lock:  # the store's own lock, already held by this thread
            store.save_registration(SALES_ETL.model_copy(update={"healing_enabled": True}))
            assert store.effective_registration(record).pipeline_id == "sales_etl"
            assert store.current_registration("sales_etl") is not None
        done.set()

    t = threading.Thread(target=nested, daemon=True)
    t.start()
    t.join(timeout=DEADLINE)
    assert done.is_set(), "re-entrant registration read deadlocked"


@pytest.mark.parametrize("kind", ["memory", "sqlite-file"])
def test_new_store_methods_under_concurrent_load_do_not_deadlock(kind, tmp_path):
    store = InMemoryHealingStore() if kind == "memory" else sqlite_file_store(tmp_path)
    store.save_registration(SALES_ETL)
    record = incident(store)
    plan = automatable_plan(approval_status=ApprovalStatus.APPROVED)
    store.save_plan(plan)
    store.add_approval(ApprovalRecord(
        approval_id="apr-1", remediation_id=plan.remediation_id, plan_version=1, plan_hash=compute_plan_hash(plan),
        decision=ApprovalDecision.APPROVED, decided_by="alice", role=Role.APPROVER, decided_at=T0,
        expires_at=T0 + timedelta(hours=1)))
    winners: list[int] = []

    def work(i: int) -> None:
        for n in range(40):
            store.save_registration(SALES_ETL.model_copy(update={"healing_enabled": (i + n) % 2 == 0}))
            store.current_registration("sales_etl")
            store.effective_registration(record)
            store.save_incident(record)
            if n == 0 and store.write_ahead(plan.remediation_id, expected_hash=compute_plan_hash(plan),
                                            approval_ids=["apr-1"], action_execution_id=f"aex-{i}",
                                            idempotency_key=f"k-{i}", now=T0) is not None:
                winners.append(i)

    errors = run_threads(work)
    assert errors == []
    assert len(winners) == 1  # compare-and-set still has exactly one winner under the new reads


def test_registration_save_under_the_api_lock_does_not_deadlock_with_readers(tmp_path):
    """POST /pipelines/register runs the I22 void hook under the API's global lock; concurrent Solution-card reads
    use the same store methods without that lock. A SQLite file, as deployed: the in-memory SQLite used by most API
    tests shares one connection (StaticPool), which is not safe for concurrent requests."""
    from tests.integration.test_guided_fix import diagnose, guided_api

    api, _ = guided_api(live=False, env={"DATABASE_URL": f"sqlite:///{(tmp_path / 'api.db').as_posix()}"})
    incident_id = diagnose(api)
    reg = api.get("/pipelines/sales_etl").json()
    from core.models.enums import PrincipalType, Role
    from security.auth import create_principal

    for i in range(0, 6, 2):  # SPEC L5: approver_ids may list only real HUMAN APPROVERs
        for n in range(5):
            create_principal(api.container.principals, f"extra-{i}-{n}", PrincipalType.HUMAN,
                             frozenset({Role.APPROVER}))

    def work(i: int) -> None:
        for n in range(5):
            if i % 2 == 0:
                r = api.post("/pipelines/register", who="human-admin",
                             json={**reg, "approver_ids": [*reg["approver_ids"], f"extra-{i}-{n}"]})
                assert r.status_code == 201, r.text
            else:
                assert api.get(f"/incidents/{incident_id}/solution").status_code == 200

    assert run_threads(work, count=6) == []
