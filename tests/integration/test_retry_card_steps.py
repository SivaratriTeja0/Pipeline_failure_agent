"""Retry-eligible (AUTO_RETRY) Solution cards: "How to fix it" is written by code from this incident, not a generic
template (found in the 2026-10-15 rehearsal: "Read the cause below... Check the exact plan... Accept & fix").

Each step cites real evidence from the incident and says something specific:
- why a retry should work: the cause-cleared evidence the plan rests on, with its basis (DIRECT, or INFERRED and
  capped at MEDIUM);
- why re-running is safe: the rerun-safety result and the rules that decided it, citing the [triage] marker line
  when the failed attempt logged one;
- exactly which task instances will be cleared, and nothing else;
- what to watch after the retry, for the diagnosed category;
- then Accept & fix (approvers) or Request approval.
A real model's steps still replace these when they pass every check (unchanged)."""

import pytest

from core.evidence.conventions import TRIAGE_MARKERS
from core.remediation.guidance import RETRY_WATCH
from core.taxonomy.categories import FailureCategory as FC
from tests.integration.test_guided_fix import RUN, card_of, diagnose, guided_api

GENERIC = ("Read the cause below and the evidence it cites.",
           "If it looks right, click Accept & fix (approvers only), or Request approval.")


def hero_card():
    api, _ = guided_api()
    incident_id = diagnose(api)
    solution = card_of(api, incident_id)
    report = api.get(f"/triage/{incident_id}").json()
    return api, solution, report


def step_starting(card, prefix: str) -> dict:
    matches = [s for s in card["steps"] if s["text"].startswith(prefix)]
    assert len(matches) == 1, [s["text"][:60] for s in card["steps"]]
    return matches[0]


def test_the_hero_retry_card_has_incident_specific_steps_not_the_generic_template():
    _, solution, report = hero_card()
    card = solution["card"]
    assert card["fix_type"] == "AUTO_RETRY" and report["llm_mode"] == "MOCK"
    assert GENERIC[0] not in [s["text"] for s in card["steps"]]
    known = {e["evidence_id"] for e in report["evidence"]}
    for step in card["steps"]:
        assert step["evidence_ids"] and set(step["evidence_ids"]) <= known, step


def test_why_a_retry_should_work_cites_the_cause_cleared_evidence_and_its_basis():
    _, solution, report = hero_card()
    plan = solution["plan"]["plan"]
    step = step_starting(solution["card"], "Why a retry should work:")
    assert set(step["evidence_ids"]) <= set(plan["cause_cleared_evidence_ids"]) and step["evidence_ids"]
    # the hero's evidence is other tasks in the same pool: INFERRED, so fix confidence is capped at MEDIUM
    assert "INFERRED" in step["text"] and "capped at MEDIUM" in step["text"]
    cleared = [e for e in report["evidence"] if e["evidence_id"] in step["evidence_ids"]]
    assert all(e["description"] in step["text"] for e in cleared)  # quoted in full, not cut off


def test_why_re_running_is_safe_names_the_result_the_rules_and_cites_the_marker_line():
    _, solution, report = hero_card()
    step = step_starting(solution["card"], "Why re-running is safe:")
    assert report["rerun_safety"] in step["text"]
    marker_ids = {e["evidence_id"] for e in report["evidence"] if e["metadata"].get(TRIAGE_MARKERS)}
    assert marker_ids and marker_ids & set(step["evidence_ids"])
    assert "before its first write" in step["text"]


def test_the_plan_step_lists_exactly_the_task_instances_and_nothing_else():
    _, solution, _ = hero_card()
    plan = solution["plan"]["plan"]
    step = step_starting(solution["card"], "Check the exact plan:")
    for ti in plan["task_instances_to_clear"]:
        assert f"{ti['task_id']} (try {ti['try_number']}, {ti['observed_state']})" in step["text"]
    assert RUN in step["text"] and "nothing else" in step["text"]


def test_the_watch_step_is_the_categorys_and_the_card_ends_with_the_decision():
    _, solution, report = hero_card()
    card = solution["card"]
    category = FC(report["failure_category"])
    watch = step_starting(card, "After the retry:")
    assert watch["text"] == "After the retry: " + RETRY_WATCH[category].replace("{task}", "load")
    assert card["steps"][-1]["text"] == GENERIC[1]


@pytest.mark.parametrize("category", [FC.NETWORK_CONNECTIVITY, FC.INFRASTRUCTURE, FC.RESOURCE_QUOTA,
                                      FC.UPSTREAM_DEPENDENCY, FC.CONCURRENCY, FC.ORCHESTRATION_STATE])
def test_every_retry_eligible_category_has_its_own_watch_text(category):
    from actions.registry import ACTION_REGISTRY
    from core.models.enums import ActionType

    assert category in ACTION_REGISTRY.get(ActionType.RETRY_FAILED_TASK).eligible_categories
    text = RETRY_WATCH[category]
    assert "again" in text and "escalat" in text  # never "retry until it works"
    assert text != RETRY_WATCH[FC.OTHER_UNKNOWN]


def test_retry_watch_covers_every_category_eligible_for_a_retry():
    from actions.registry import ACTION_REGISTRY

    eligible = set().union(*(spec.eligible_categories for spec in ACTION_REGISTRY.specs.values()))
    assert eligible <= set(RETRY_WATCH)
