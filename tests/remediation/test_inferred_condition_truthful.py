"""The inferred-basis condition states only what the evidence shows (SPEC L1, follow-up to B-01).

The old text ("the failed task itself has not run successfully since") was an unchecked claim: the pool evidence
never looked at the failed task's own later runs. The adapter now records what it checked about the failed task
(``same_task_later``: how many later runs of it were read, the read limit, and any later successes), and the
condition is built from that alone:
- not checked          -> it says so, and makes no claim either way;
- checked, none found  -> "no later success ... among the N later run(s) of it read (at most W are read)";
- checked, successes   -> it names them.
"""

import re
from datetime import datetime, timezone

import pytest

from core.evidence.conventions import BASIS_INFERRED, CAUSE_CLEARED_BASIS, SAME_TASK_LATER, SHARED_RESOURCE
from core.models.enums import EvidenceCategory, Reliability
from core.models.evidence import EvidenceItem, Provenance
from core.remediation.classification import INFERRED_CONDITION_ID, inferred_basis_condition
from demo.fake_airflow.state import simulate_test_run
from tests.integration.test_guided_fix import card_of, diagnose, guided_api

NOW = datetime(2026, 10, 9, 1, 0, tzinfo=timezone.utc)
POOL = "pool 'warehouse_pool'"


def pool_item(same_task: dict | None, eid: str = "e-pool") -> EvidenceItem:
    meta: dict = {"cause_cleared_candidate": True, CAUSE_CLEARED_BASIS: BASIS_INFERRED, SHARED_RESOURCE: POOL}
    if same_task is not None:
        meta[SAME_TASK_LATER] = same_task
    return EvidenceItem(
        evidence_id=eid, category=EvidenceCategory.RUN_HISTORY, source="s", platform="airflow", execution_id="r",
        description="d", reliability=Reliability.MEDIUM, metadata=meta,
        provenance=Provenance(adapter="airflow", capability="run_history", tool="get_run_history", source="s",
                              collected_at=NOW, investigation_cycle=1))


CASES = {
    "not checked": None,
    "checked, none read": {"task_id": "load", "read": 0, "read_limit": 25, "later_successes": []},
    "checked, none succeeded": {"task_id": "load", "read": 3, "read_limit": 25, "later_successes": []},
    "checked, one succeeded": {"task_id": "load", "read": 2, "read_limit": 25,
                               "later_successes": ["manual__2026-10-09T00:30:00+00:00"]},
    "checked, many succeeded": {"task_id": "load", "read": 6, "read_limit": 25,
                                "later_successes": [f"scheduled__2026-10-0{d}T00:00:00+00:00" for d in range(1, 6)]},
}


def claims(text: str) -> dict:
    """What the condition text asserts about the failed task itself."""
    return {
        "absolute_never": bool(re.search(r"has not run successfully since", text)),
        "none_found": "no later success" in text or "no later run" in text,
        "succeeded": "itself succeeded" in text,
        "not_checked": "was not checked" in text,
        "numbers": [int(n) for n in re.findall(r"\b(\d+) later run", text)],
        "limit": [int(n) for n in re.findall(r"at most (\d+)", text)],
    }


@pytest.mark.parametrize("case", list(CASES))
def test_the_condition_never_states_something_the_evidence_does_not_show(case):
    same_task = CASES[case]
    text = inferred_basis_condition([pool_item(same_task)]).text
    said = claims(text)
    assert text.startswith(f"The cause is inferred to have cleared from other tasks sharing {POOL}")
    assert not said["absolute_never"], "an unbounded claim no read can support"
    if same_task is None:
        assert said["not_checked"] and not said["none_found"] and not said["succeeded"]
        assert not said["numbers"] and not said["limit"]
        return
    assert not said["not_checked"]
    assert said["limit"] == [same_task["read_limit"]], "the read window is stated"
    successes = same_task["later_successes"]
    if successes:
        assert said["succeeded"] and not said["none_found"]
        assert said["numbers"][0] == len(successes)
        for run_id in successes[:3]:
            assert run_id in text
        assert ("and 2 more" in text) == (len(successes) == 5)
    else:
        assert said["none_found"] and not said["succeeded"]
        if same_task["read"]:
            assert said["numbers"] == [same_task["read"]]


def test_the_condition_is_deterministic_for_each_case():
    for same_task in CASES.values():
        assert inferred_basis_condition([pool_item(same_task)]) == inferred_basis_condition([pool_item(same_task)])


def test_several_inferred_items_use_the_check_that_was_made():
    """A Generic item (nothing checked) next to an Airflow pool item (checked): the checked facts are stated."""
    checked = CASES["checked, none succeeded"]
    text = inferred_basis_condition([pool_item(None, "e-a"), pool_item(checked, "e-b")]).text
    assert "no later success" in text and "was not checked" not in text


def test_condition_id_and_rule_are_unchanged():
    cond = inferred_basis_condition([pool_item(None)])
    assert cond.condition_id == INFERRED_CONDITION_ID and cond.source_rule == "L1.inferred_basis"


# ---------------------------------------------------------------- end to end: what the adapter really checked


def plan_condition(api, incident_id: str) -> str:
    plan = card_of(api, incident_id)["plan"]["plan"]
    return next(c["text"] for c in plan["conditions"] if c["condition_id"] == INFERRED_CONDITION_ID)


def same_task_meta(api, incident_id: str) -> dict:
    evidence = api.get(f"/triage/{incident_id}").json()["evidence"]
    return next(e["metadata"][SAME_TASK_LATER] for e in evidence if SAME_TASK_LATER in e["metadata"])


def test_hero_with_no_later_run_of_the_task_says_none_was_found_and_the_window():
    api, _ = guided_api(live=False)
    incident_id = diagnose(api)
    meta = same_task_meta(api, incident_id)
    text = plan_condition(api, incident_id)
    assert meta["later_successes"] == [] and f"at most {meta['read_limit']}" in text
    assert "no later" in text and "load" in text


def test_hero_with_a_later_success_of_the_task_names_that_run():
    """The pool still clears a network cause; the condition now truthfully says load itself succeeded later."""
    api, _ = guided_api(live=False)
    run_id = simulate_test_run(api.state, "sales_etl", "load", succeeded=True, at=api.clock().isoformat())
    api.clock.advance(60)
    incident_id = diagnose(api)
    meta = same_task_meta(api, incident_id)
    text = plan_condition(api, incident_id)
    assert meta["later_successes"] == [run_id]
    assert run_id in text and "itself succeeded" in text and "no later success" not in text
