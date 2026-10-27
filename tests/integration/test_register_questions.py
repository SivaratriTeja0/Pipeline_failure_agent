"""Register Pipeline asks the four import questions instead of task-policy JSON, and picks approvers from a list.

- GET /pipelines/{id} shows each task's answers derived from its policy (policy_answers, a read-only view), or null
  when the policy is one the four questions cannot express (e.g. full_refresh, or a risk field set): such a policy is
  kept exactly as stored. Sent back, policy_answers is dropped, so a client that reads, edits task_policies and posts
  back gets exactly its edit.
- POST /pipelines/register accepts task_answers: the server turns them into policies with the same mapping as import;
  every task without answers keeps the policy it was sent with. A task sent with a policy and answers that disagree is
  refused. Nothing about healing, approvers or declarations changes through the answers.
- GET /approver-candidates (ENGINEER or ADMIN) lists the principals that may be listed as approvers: enabled HUMAN
  principals holding APPROVER. The server still refuses anything else at registration (SPEC L5).
"""

import httpx
import pytest

from core.models.enums import PrincipalType, Role
from security.auth import OPERATOR_CLI, create_principal
from tests.api_helpers import build_api
from tests.integration.test_servers_start import app_for
from tests.integration.test_set_up_healing_ui import start_server

UPSERT = {"writes": "upsert", "repeat_safe": "yes", "state": "none", "overlap": "not_allowed"}
UNKNOWN = {"writes": "dont_know", "repeat_safe": "dont_know", "state": "dont_know", "overlap": "dont_know"}
UPSERT_POLICY = {"task_type": "upsert", "write_mode": "upsert", "idempotent": True, "state_mechanism": "none",
                 "retry_behavior": "unknown", "duplicate_risk": "unknown", "partial_write_risk": "unknown",
                 "concurrency_behavior": "forbid_overlap"}
CUSTOM = {"task_type": "full_refresh", "write_mode": "overwrite", "idempotent": True, "state_mechanism": "none",
          "retry_behavior": "unknown", "duplicate_risk": "low", "partial_write_risk": "unknown",
          "concurrency_behavior": "forbid_overlap"}


def register(api, who="human-admin", **body):
    base = {"pipeline_id": "orders_etl", "platform": "airflow", "environment": "development",
            "healing_enabled": False, "allowed_actions": [], "approver_ids": []}
    return api.post("/pipelines/register", who=who, json={**base, **body})


# ---------------------------------------------------------------- answers in, policies out


def test_answers_become_policies_with_the_import_mapping():
    api = build_api()
    saved = register(api, task_answers={"load": UPSERT, "export": UNKNOWN})
    assert saved.status_code == 201, saved.text
    reg = api.get("/pipelines/orders_etl").json()
    assert reg["task_policies"]["load"] == UPSERT_POLICY
    assert reg["task_policies"]["export"]["idempotent"] is None
    assert reg["task_policies"]["export"]["state_mechanism"] == "unknown"
    assert reg["policy_answers"] == {"load": UPSERT, "export": UNKNOWN}


def test_a_policy_the_questions_cannot_express_is_shown_as_null_and_kept_exactly():
    api = build_api()
    assert register(api, task_policies={"rebuild": CUSTOM, "load": UPSERT_POLICY}).status_code == 201
    reg = api.get("/pipelines/orders_etl").json()
    assert reg["policy_answers"] == {"rebuild": None, "load": UPSERT}
    # saving answers for load only: rebuild is sent back as it was and kept exactly
    again = register(api, task_policies={"rebuild": CUSTOM}, task_answers={"load": UNKNOWN})
    assert again.status_code == 201, again.text
    after = api.get("/pipelines/orders_etl").json()["task_policies"]
    assert after["rebuild"] == CUSTOM and after["load"]["idempotent"] is None


def test_a_registration_sent_back_as_read_keeps_every_policy():
    """A client that posts back what GET returned sends null answers for policies the questions cannot express:
    they mean "keep it", never a refusal or a rewrite."""
    api = build_api()
    assert register(api, task_policies={"rebuild": CUSTOM, "load": UPSERT_POLICY}).status_code == 201
    read = api.get("/pipelines/orders_etl").json()
    again = api.post("/pipelines/register", who="human-admin", json=read)
    assert again.status_code == 201, again.text
    assert api.get("/pipelines/orders_etl").json()["task_policies"] == read["task_policies"]


def test_a_policy_and_answers_that_disagree_for_one_task_are_refused_and_nothing_is_saved():
    api = build_api()
    refused = register(api, task_policies={"load": CUSTOM}, task_answers={"load": UPSERT})
    assert refused.status_code == 422 and "disagree for load" in refused.text
    assert api.get("/pipelines/orders_etl").status_code == 404
    agreeing = register(api, task_policies={"load": UPSERT_POLICY}, task_answers={"load": UPSERT})
    assert agreeing.status_code == 201


def test_a_client_that_edits_a_policy_after_reading_gets_exactly_its_edit():
    """The read-only answers view, sent back stale, never overrides an edited policy."""
    api = build_api()
    assert register(api, task_answers={"load": UPSERT}).status_code == 201
    read = api.get("/pipelines/orders_etl").json()
    read["task_policies"]["load"]["idempotent"] = False
    assert api.post("/pipelines/register", who="human-admin", json=read).status_code == 201
    after = api.get("/pipelines/orders_etl").json()
    assert after["task_policies"]["load"]["idempotent"] is False
    assert after["policy_answers"]["load"]["repeat_safe"] == "no"


@pytest.mark.parametrize("bad", [{"writes": "sometimes", "repeat_safe": "yes", "state": "none", "overlap": "allowed"},
                                 {"writes": "upsert"}, "upsert"])
def test_malformed_answers_are_refused_and_nothing_is_saved(bad):
    api = build_api()
    refused = register(api, task_answers={"load": bad})
    assert refused.status_code == 422
    assert api.get("/pipelines/orders_etl").status_code == 404


def test_answers_cannot_turn_healing_on_or_list_approvers():
    api = build_api()
    refused = register(api, who="human-engineer", healing_enabled=True, allowed_actions=["RETRY_FAILED_TASK"],
                       approver_ids=["alice"], task_answers={"load": UPSERT})
    assert refused.status_code == 403  # SPEC L5: turning healing on or changing approvers needs a HUMAN ADMIN
    saved = register(api, who="human-engineer", task_answers={"load": UPSERT})
    assert saved.status_code == 201
    reg = api.get("/pipelines/orders_etl").json()
    assert reg["healing_enabled"] is False and reg["approver_ids"] == []


def test_changing_an_answer_still_voids_plans_resting_on_that_tasks_declaration():
    """The answers go through the same registration path, so SPEC F1's digest check still applies."""
    from tests.integration.test_guided_fix import guided_api

    api, _ = guided_api(live=False)
    reg = api.get("/pipelines/sales_etl").json()
    assert reg["policy_answers"]["load"] is not None
    answers = {**reg["policy_answers"]["load"], "overlap": "allowed"}
    policies = {t: p for t, p in reg["task_policies"].items() if t != "load"}  # load is sent as answers only
    saved = api.post("/pipelines/register", who="human-admin",
                     json={**reg, "task_policies": policies, "task_answers": {"load": answers}})
    assert saved.status_code == 201, saved.text
    assert api.get("/pipelines/sales_etl").json()["task_policies"]["load"]["concurrency_behavior"] == "allow_overlap"


# ---------------------------------------------------------------- approver candidates


def test_approver_candidates_are_enabled_human_approvers_only():
    api = build_api()
    _, api.tokens["gone"] = create_principal(api.container.principals, "gone", PrincipalType.HUMAN,
                                             frozenset({Role.APPROVER}), created_by=OPERATOR_CLI)
    api.container.principals.update("gone", disabled=True)
    listed = api.get("/approver-candidates", who="human-admin")
    assert listed.status_code == 200
    ids = listed.json()["approver_ids"]
    assert ids == sorted(ids)
    assert {"alice", "carol", "human-approver"} <= set(ids)
    for never in ("service-approver", "human-admin", "human-engineer", "human-viewer", "gone"):
        assert never not in ids
    assert set(listed.json()) == {"approver_ids"}  # ids only: no roles, tokens or anything else


@pytest.mark.parametrize("who, status", [("human-engineer", 200), ("human-admin", 200), ("human-viewer", 403),
                                         ("human-approver", 403), ("service-engineer", 200)])
def test_who_may_list_approver_candidates(who, status):
    assert build_api().get("/approver-candidates", who=who).status_code == status


def test_demo_approver_candidates():
    api = build_api(demo_auth=True)
    listed = api.client.get("/approver-candidates", headers={"X-Demo-Principal": "demo-admin"})
    assert listed.json()["approver_ids"] == ["demo-approver-2", "demo-engineer"]


# ---------------------------------------------------------------- the page


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    url, proc, log = start_server(tmp_path_factory.mktemp("register-questions"))
    admin = {"X-Demo-Principal": "demo-admin"}
    body = {"pipeline_id": "sales_etl", "platform": "airflow", "environment": "development",
            "healing_enabled": False, "allowed_actions": ["RETRY_FAILED_TASK"], "approver_ids": ["demo-engineer"],
            "task_policies": {"extract": UPSERT_POLICY, "rebuild": CUSTOM}}
    assert httpx.post(f"{url}/pipelines/register", json=body, headers=admin).status_code == 201
    try:
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


def registration(url):
    return httpx.get(f"{url}/pipelines/sales_etl", headers={"X-Demo-Principal": "demo-admin"}).json()


def open_register(url):
    at = app_for(url, "Register Pipeline", principal="demo-admin")
    next(s for s in at.selectbox if s.label == "Start from").set_value("sales_etl")
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def question(at, task, label):
    return next(s for s in at.selectbox if s.key and s.key.endswith(f"-{task}-{label}"))


def test_the_page_asks_the_four_questions_and_keeps_a_custom_policy(server):
    at = open_register(server)
    assert question(at, "extract", "writes").value == "upsert"
    assert question(at, "extract", "overlap").value == "not_allowed"
    assert not [s for s in at.selectbox if s.key and "-rebuild-" in s.key]  # not expressible: no questions
    assert any("rebuild" in c.value and "kept as it is" in c.value for c in at.caption)
    assert not [t for t in at.text_area if t.label.startswith("Task execution policies (JSON")]


def test_saving_unchanged_keeps_every_policy_exactly(server):
    before = registration(server)
    at = open_register(server)
    next(b for b in at.button if b.label == "Register pipeline").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    assert registration(server)["task_policies"] == before["task_policies"]


def test_changing_one_answer_changes_only_that_task(server):
    before = registration(server)
    at = open_register(server)
    question(at, "extract", "overlap").set_value("allowed")
    next(b for b in at.button if b.label == "Register pipeline").click()
    at.run()
    after = registration(server)["task_policies"]
    assert after["extract"]["concurrency_behavior"] == "allow_overlap"
    assert after["rebuild"] == before["task_policies"]["rebuild"]


def test_approvers_are_picked_from_the_candidates(server):
    at = open_register(server)
    picker = next(m for m in at.multiselect if m.label == "Approvers")
    assert set(picker.options) == {"demo-approver-2", "demo-engineer"}
    assert list(picker.value) == ["demo-engineer"]
    assert not [t for t in at.text_input if t.label.startswith("Approver ids")]


def test_a_new_pipeline_is_registered_from_the_task_ids_and_the_answers(server):
    at = app_for(server, "Register Pipeline", principal="demo-admin")
    next(t for t in at.text_input if t.label == "Task ids (comma-separated)").set_value("pull, push")
    at.run()
    next(t for t in at.text_input if t.label == "Pipeline id").set_value("orders_etl")
    question(at, "pull", "writes").set_value("none")
    question(at, "pull", "repeat_safe").set_value("yes")
    question(at, "pull", "state").set_value("none")
    question(at, "pull", "overlap").set_value("allowed")
    next(b for b in at.button if b.label == "Register pipeline").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    reg = httpx.get(f"{server}/pipelines/orders_etl", headers={"X-Demo-Principal": "demo-admin"}).json()
    assert reg["policy_answers"]["pull"] == {"writes": "none", "repeat_safe": "yes", "state": "none",
                                             "overlap": "allowed"}
    assert reg["policy_answers"]["push"] == UNKNOWN  # left at "Don't know"
    assert reg["healing_enabled"] is False
