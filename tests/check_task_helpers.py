"""Shared fixtures for the I23 tests (SPEC L9a): the hero DAG with a check task, ``validate_load``, downstream of
``load`` (the covered task), with a write-nothing policy. FAKE AIRFLOW (DEMO) only."""

from typing import Any

from core.models.enums import StateMechanism, TaskType, WriteMode
from core.models.policy import TaskExecutionPolicy
from core.safety.check_declaration import CheckTaskDeclaration
from core.safety.declaration import policy_digest
from demo.scenarios.run_triage import DEMO_NOW
from tests.api_helpers import build_api
from tests.healing_helpers import HERO_RUN, build, trigger

DAYS = 90
CHECK = "validate_load"
CHECK_POLICY = TaskExecutionPolicy(task_type=TaskType.VALIDATION_ONLY, write_mode=WriteMode.NONE, idempotent=True,
                                   state_mechanism=StateMechanism.NONE, concurrency_behavior="forbid_overlap")
GRAPH = {"extract": [], "load": ["extract"], "publish": ["load"], CHECK: ["load"]}  # task -> direct upstream
STATEMENTS = {"checks_covered_data": True, "writes_nothing": True, "fails_when_check_fails": True}
DECLARE = f"/pipelines/sales_etl/tasks/{CHECK}/check-declaration"


def declaration(*, at=DEMO_NOW, by="alice", covered=("load",), task=CHECK, policy=CHECK_POLICY,
                **update: Any) -> CheckTaskDeclaration:
    return CheckTaskDeclaration(pipeline_id="sales_etl", task_id=task, covered_task_ids=list(covered),
                                declared_by=by, declared_at=at, policy_digest=policy_digest(policy),
                                **STATEMENTS).model_copy(update=update)


def add_check(*, before: str = "upstream_failed", trigger_rule: str = "all_success", covers: str = "load",
              task: str = CHECK):
    """Give sales_etl a check task downstream of ``covers``; its instance in the failed run starts as ``before``."""
    def mutate(state) -> None:
        dag = next(d for d in state.dags if d["dag_id"] == "sales_etl")
        template = next(t for t in dag["tasks"] if t["task_id"] == "publish")
        parent = next(t for t in dag["tasks"] if t["task_id"] == covers)
        parent["downstream_task_ids"] = [*parent["downstream_task_ids"], task]
        dag["tasks"].append({**template, "task_id": task, "downstream_task_ids": [], "trigger_rule": trigger_rule})
        ti = next(t for t in state.task_instances if t["dag_run_id"] == HERO_RUN and t["task_id"] == "publish")
        # As real Airflow shows them (live runs, 2026-10-16): a check that ran has try 1; one that never ran
        # (upstream_failed, or skipped by its trigger rule) has try 0 and start = end.
        ran = before in ("success", "failed")
        state.task_instances.append({**ti, "task_id": task, "state": before, "try_number": 1 if ran else 0,
                                     "start_date": "2026-10-09T00:04:20+00:00" if ran else "2026-10-09T00:04:30+00:00",
                                     "end_date": "2026-10-09T00:04:30+00:00"})
    return mutate


def register_check(h, policy: TaskExecutionPolicy = CHECK_POLICY, task: str = CHECK) -> None:
    reg = h.registration.model_copy(update={"task_policies": {**h.registration.task_policies, task: policy}})
    h.store.save_registration(reg)
    h.registration = reg


def check_harness(*, before: str = "upstream_failed", trigger_rule: str = "all_success", covers: str = "load",
                  declare: bool = True, after: str | None = None, mutate=None, extra_checks: tuple[str, ...] = ()):
    def setup(state) -> None:
        add_check(before=before, trigger_rule=trigger_rule, covers=covers)(state)
        for extra in extra_checks:
            add_check(task=extra, covers=covers)(state)
        if mutate is not None:
            mutate(state)
    h = build(run_triage=False, mutate=setup)
    if after is not None:
        h.state.clear_task_outcomes = {CHECK: after}
    register_check(h)
    for extra in extra_checks:  # registered before the diagnosis, like the main check
        register_check(h, task=extra)
    if declare:
        for task in (CHECK, *extra_checks):
            h.orch.declare_check_task("sales_etl", task, h.registration, h.who("alice"),
                                      covered_task_ids=[covers], **STATEMENTS)
    h.triage = trigger(h, "hero_transient_network")
    return h


def verified(h):
    h.approve()
    plan = h.plan
    return plan.verification_status, plan.verification_depth, plan.verification_result or {}


def api_with_check():
    api = build_api(live=False)
    add_check()(api.state)
    assert api.register().status_code == 201
    reg = api.get("/pipelines/sales_etl").json()
    reg["task_policies"][CHECK] = CHECK_POLICY.model_dump(mode="json")
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    return api
