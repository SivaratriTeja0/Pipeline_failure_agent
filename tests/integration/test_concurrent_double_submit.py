"""Concurrent double submit across two "API processes" (A-04, I6): two independent database engines on the
same database race the write-ahead for one approved plan. Exactly one wins; the approval is consumed once;
one execution row exists; the loser's stale block never overwrites the winner's record.

Runs on a shared SQLite file always, and on PostgreSQL when TEST_POSTGRES_URL is set (throwaway schema).
"""

import threading

import pytest

from actions.store import StoreError, revalidated
from core.models.enums import ExecutionStatus
from core.models.remediation import compute_plan_hash
from database.repository import Database, SqlHealingStore
from tests.healing_helpers import build
from tests.integration.test_database_portability import pg_schema_url  # noqa: F401  (fixture)

ROUNDS = 5


def approved_plan():
    h = build()  # in-memory: only used to produce a real approved plan, its incident and approval records
    h.approve("alice", execute=False)
    return h, h.plan, h.store.get_incident(h.incident_id), h.store.approvals_for(h.plan.remediation_id)


def race(url: str) -> None:
    h, plan, incident, approvals = approved_plan()
    engines = [Database(url), Database(url)]  # two processes: separate engines and connection pools
    stores = [SqlHealingStore(db) for db in engines]
    stores[0].save_incident(incident)
    stores[0].save_plan(plan)
    for record in approvals:
        stores[0].add_approval(record)

    barrier = threading.Barrier(2)
    results: list[object] = [None, None]

    def submit(i: int) -> None:
        barrier.wait()
        try:
            results[i] = stores[i].write_ahead(
                plan.remediation_id, expected_hash=compute_plan_hash(plan),
                approval_ids=[a.approval_id for a in approvals], action_execution_id=f"aex-{i}",
                idempotency_key="k" * 64, now=h.clock())
        except StoreError as exc:  # e.g. SQLite "database is locked": the loser simply does not get to run
            results[i] = exc

    threads = [threading.Thread(target=submit, args=(i,)) for i in (0, 1)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    winners = [i for i, r in enumerate(results) if r is not None and not isinstance(r, Exception)]
    assert len(winners) == 1, results
    winner, loser = winners[0], 1 - winners[0]
    persisted = stores[loser].get_plan(plan.remediation_id)
    assert persisted.execution_status is ExecutionStatus.QUEUED
    assert persisted.action_execution_id == f"aex-{winner}"
    assert all(a.consumed for a in stores[loser].approvals_for(plan.remediation_id))
    assert len(stores[loser].executions()) == 1

    # The loser, still holding its stale NOT_EXECUTED copy, tries to block it: refused, winner untouched.
    stale_block = revalidated(plan, execution_status=ExecutionStatus.BLOCKED, block_reason="lost the race")
    assert stores[loser].save_plan_if_unexecuted(stale_block) is False
    assert stores[winner].get_plan(plan.remediation_id).action_execution_id == f"aex-{winner}"
    for db in engines:
        db.engine.dispose()


@pytest.mark.parametrize("round_", range(ROUNDS))
def test_concurrent_double_submit_sqlite(tmp_path, round_):
    race(f"sqlite:///{(tmp_path / 'shared.db').as_posix()}")


@pytest.mark.parametrize("round_", range(ROUNDS))
def test_concurrent_double_submit_postgres(pg_schema_url, round_):  # noqa: F811
    race(pg_schema_url)
