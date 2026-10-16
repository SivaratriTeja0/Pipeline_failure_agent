"""I23 (SPEC L9a): the check-task declaration itself, its store, endpoints, audit, and that it never touches a plan.

Verification is in test_check_verification.py; diagnosis and classification in test_check_classification.py.
"""

from datetime import timedelta

import pytest

from core.models.enums import TaskType, WriteMode
from core.models.remediation import compute_plan_hash
from core.safety.check_declaration import (
    CheckTaskDeclaration,
    check_check_declaration,
    check_task_refusal,
    declared_check_line,
)
from core.safety.declaration import policy_digest
from demo.scenarios.run_triage import DEMO_NOW
from tests.check_task_helpers import (
    CHECK,
    CHECK_POLICY,
    DAYS,
    DECLARE,
    GRAPH,
    STATEMENTS,
    add_check,
    api_with_check,
    check_harness,
    declaration,
)


@pytest.mark.parametrize("missing", list(STATEMENTS))
def test_I23_dont_know_or_a_missing_yes_is_not_a_declaration(missing):
    with pytest.raises(ValueError, match="don.t know"):  # pydantic wraps it; the service raises DeclarationError
        CheckTaskDeclaration(pipeline_id="sales_etl", task_id=CHECK, covered_task_ids=["load"], declared_by="alice",
                             declared_at=DEMO_NOW, policy_digest=policy_digest(CHECK_POLICY),
                             **{**STATEMENTS, missing: False})


@pytest.mark.parametrize("update, why", [
    ({"write_mode": WriteMode.APPEND, "task_type": TaskType.APPEND}, "write mode"),
    ({"write_mode": WriteMode.UNKNOWN}, "write mode"),
    ({"write_mode": WriteMode.OVERWRITE, "task_type": TaskType.OVERWRITE}, "write mode"),
])
def test_I23_only_a_write_nothing_task_can_be_declared(update, why):
    assert check_task_refusal(CHECK_POLICY) is None
    assert why in check_task_refusal(CHECK_POLICY.model_copy(update=update))


@pytest.mark.parametrize("graph, valid", [
    (GRAPH, True),
    ({**GRAPH, CHECK: ["extract"]}, False),                    # load is not upstream of the check
    ({k: v for k, v in GRAPH.items() if k != CHECK}, False),   # the check task is gone from the DAG
    (None, False),                                              # the graph could not be read
])
def test_I23_only_a_task_downstream_of_every_covered_task_counts(graph, valid):
    got = check_check_declaration(declaration(), CHECK_POLICY, graph, now=DEMO_NOW + timedelta(hours=1),
                                  ttl_days=DAYS)
    assert got.valid is valid, got.reason


def test_I23_covered_tasks_count_when_upstream_through_other_tasks():
    deep = {**GRAPH, CHECK: ["publish"]}  # extract -> load -> publish -> check
    assert check_check_declaration(declaration(covered=("extract", "load")), CHECK_POLICY, deep,
                                   now=DEMO_NOW + timedelta(hours=1), ttl_days=DAYS).valid


@pytest.mark.parametrize("offset, valid", [(-1, True), (0, False), (1, False)])
def test_I23_a_declaration_is_valid_one_second_before_expiry_and_absent_at_and_after_it(offset, valid):
    now = DEMO_NOW + timedelta(days=DAYS, seconds=offset)
    assert check_check_declaration(declaration(), CHECK_POLICY, GRAPH, now=now, ttl_days=DAYS).valid is valid


@pytest.mark.parametrize("change, why", [
    ({"revoked_at": DEMO_NOW + timedelta(hours=1), "revoked_by": "alice"}, "revoked"),
    ({"declared_at": DEMO_NOW + timedelta(days=1)}, "after the current time"),
])
def test_I23_a_revoked_or_future_dated_declaration_counts_as_absent(change, why):
    got = check_check_declaration(declaration(**change), CHECK_POLICY, GRAPH, now=DEMO_NOW + timedelta(hours=2),
                                  ttl_days=DAYS)
    assert not got.valid and why in got.reason


def test_I23_a_changed_check_task_policy_counts_as_absent():
    changed = CHECK_POLICY.model_copy(update={"concurrency_behavior": "allow_overlap"})
    got = check_check_declaration(declaration(), changed, GRAPH, now=DEMO_NOW + timedelta(hours=1), ttl_days=DAYS)
    assert not got.valid and "policy" in got.reason


def test_I23_the_declaration_id_identifies_exactly_the_stored_declaration():
    d = declaration()
    assert d.declaration_id == declaration().declaration_id and d.declaration_id.startswith("chk-")
    assert d.model_copy(update={"reconfirmed_at": DEMO_NOW + timedelta(days=1),
                                "reconfirmed_by": "erin"}).declaration_id != d.declaration_id


def test_I23_the_report_line_is_generated_from_the_declaration_alone():
    line = declared_check_line(declaration())
    assert line == declared_check_line(declaration())
    assert line == f"a declared check task failed: {CHECK}, covering load (declared by alice on 2026-10-09)"


# ----------------------------------------------------------------------------- who, audit, register, re-import


@pytest.mark.parametrize("who, status", [
    ("human-engineer", 201), ("human-admin", 201), ("alice", 201),
    ("human-approver", 403), ("human-viewer", 403), ("service-engineer", 403), ("service-admin", 403),
])
def test_I23_only_human_engineers_or_admins_may_declare_reconfirm_or_revoke(who, status):
    api = api_with_check()
    body = {"covered_task_ids": ["load"], **STATEMENTS}
    assert api.post(DECLARE, who=who, json=body).status_code == status
    if status == 201:
        assert api.post(f"{DECLARE}/reconfirm", who=who, json={}).status_code == 200
        assert api.post(f"{DECLARE}/revoke", who=who, json={"reason": "check retired"}).status_code == 200
    else:
        assert api.container.store.get_check_declaration("sales_etl", CHECK) is None


def test_I23_identity_in_the_body_is_ignored():
    api = api_with_check()
    r = api.post(DECLARE, who="human-engineer", json={"covered_task_ids": ["load"], **STATEMENTS,
                                                      "declared_by": "mallory", "declared_at": "2020-01-01T00:00:00Z"})
    assert r.status_code == 201, r.text
    stored = api.container.store.get_check_declaration("sales_etl", CHECK)
    assert stored.declared_by == "human-engineer" and stored.declared_at.year == DEMO_NOW.year


def test_I23_declaring_a_task_not_downstream_of_the_covered_tasks_is_refused():
    api = api_with_check()
    r = api.post(DECLARE, who="human-engineer", json={"covered_task_ids": ["publish"], **STATEMENTS})
    assert r.status_code == 422 and "upstream" in r.text


def test_I23_register_cannot_set_or_change_a_declaration():
    api = api_with_check()
    reg = api.get("/pipelines/sales_etl").json()
    reg["check_declarations"] = [{"task_id": CHECK, "covered_task_ids": ["load"], "declared_by": "mallory"}]
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    assert api.container.store.get_check_declaration("sales_etl", CHECK) is None


def test_I23_re_registering_from_the_pipeline_view_keeps_the_declaration():
    api = api_with_check()
    assert api.post(DECLARE, who="human-engineer", json={"covered_task_ids": ["load"], **STATEMENTS}).status_code == 201
    before = api.container.store.get_check_declaration("sales_etl", CHECK)
    reg = api.get("/pipelines/sales_etl").json()   # the view, declarations included, sent straight back
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    assert api.container.store.get_check_declaration("sales_etl", CHECK) == before


def test_I23_a_reimport_from_connect_airflow_keeps_every_declaration():
    from tests.integration.test_guided_fix import ANSWERS, guided_api

    api, cid = guided_api()
    add_check()(api.state)
    reg = api.get("/pipelines/sales_etl").json()
    reg["task_policies"][CHECK] = CHECK_POLICY.model_dump(mode="json")
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    assert api.post(DECLARE, who="human-engineer",
                    json={"covered_task_ids": ["load"], **STATEMENTS}).status_code == 201
    before = api.container.store.get_check_declaration("sales_etl", CHECK)
    answers = {**ANSWERS, CHECK: {"writes": "none", "repeat_safe": "yes", "state": "none", "overlap": "not_allowed"}}
    again = api.post(f"/airflow-connections/{cid}/pipelines", who="human-engineer",
                     json={"pipeline_id": "sales_etl", "answers": answers})
    assert again.status_code == 201, again.text
    assert api.container.store.get_check_declaration("sales_etl", CHECK) == before
    shown = api.get("/pipelines/sales_etl").json()["check_declarations"]
    assert [d["task_id"] for d in shown] == [CHECK] and shown[0]["covered_task_ids"] == ["load"]


def test_I23_declare_reconfirm_and_revoke_each_write_their_audit_event():
    h = check_harness(declare=True)
    h.orch.reconfirm_check_task("sales_etl", CHECK, h.registration, h.who("erin"))
    h.orch.revoke_check_task("sales_etl", CHECK, h.who("root"), "check retired")
    events = [(e.event_type.value, e.actor) for e in h.audit.events("pipeline:sales_etl")
              if e.event_type.value.startswith("CHECK_TASK_")]
    assert events == [("CHECK_TASK_DECLARED", "HUMAN:alice"), ("CHECK_TASK_RECONFIRMED", "HUMAN:erin"),
                      ("CHECK_TASK_REVOKED", "HUMAN:root")]
    payload = [e.payload for e in h.audit.events("pipeline:sales_etl")
               if e.event_type.value == "CHECK_TASK_DECLARED"][0]
    assert payload["task_id"] == CHECK and payload["covered_task_ids"] == ["load"] and payload["policy_digest"]
    assert payload["expires_at"] and payload["principal"] == "alice"


# ----------------------------------------------------------------------------- plans are never touched


@pytest.mark.parametrize("action", ["declare", "reconfirm", "revoke"])
def test_I23_declarations_never_change_void_or_make_executable_any_plan(action):
    h = check_harness(declare=action != "declare")
    plan = h.plan
    before = (compute_plan_hash(plan), plan.execution_status, plan.approval_status)
    if action == "declare":
        h.orch.declare_check_task("sales_etl", CHECK, h.registration, h.who("alice"), covered_task_ids=["load"],
                                  **STATEMENTS)
    elif action == "reconfirm":
        h.orch.reconfirm_check_task("sales_etl", CHECK, h.registration, h.who("alice"))
    else:
        h.orch.revoke_check_task("sales_etl", CHECK, h.who("alice"), "check retired")
    after = h.store.get_plan(plan.remediation_id)
    assert (compute_plan_hash(after), after.execution_status, after.approval_status) == before
