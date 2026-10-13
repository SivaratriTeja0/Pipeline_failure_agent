"""Recomputed conditions are deterministic, the 409 says what changed, and the read limit is one number.

- Recomputing the code-generated conditions twice gives identical text and the same plan hash: no timestamps, no
  unstable ordering, so an approver is never sent into a loop of 409s.
- The 409 after a regeneration lists exactly which conditions were added, changed or removed.
- The adapter reads at most 25 later runs of the failed task, and that same 25 bounds the date check; the
  condition text, the SPEC, the README and the compat doc all say 25 and nothing else.
"""

import random
import re
from pathlib import Path

from adapters.airflow import adapter as airflow_adapter
from core.models.enums import AuditEventType
from core.models.remediation import compute_plan_hash
from core.remediation.classification import INFERRED_CONDITION_ID
from core.remediation.conditions import code_conditions, current_conditions
from tests.integration.test_old_plans_regenerated import OLD_L1_TEXT, approve, current_plan, hero_plan, make_old
from tests.integration.test_guided_fix import guided_api

REPO = Path(__file__).resolve().parents[2]


def stored_cause_cleared(api, plan):
    by_id = {e.evidence_id: e for e in api.container.store.get_incident(plan.incident_id).evidence}
    return [by_id[i] for i in plan.cause_cleared_evidence_ids]


def test_recomputing_twice_gives_the_same_conditions_and_hash_whatever_the_clock_or_order():
    api, _ = guided_api(live=False)
    _, plan = hero_plan(api)
    items = stored_cause_cleared(api, plan)
    first = code_conditions(items)
    api.clock.advance(3600)
    shuffled = list(items)
    random.Random(7).shuffle(shuffled)
    assert code_conditions(shuffled) == first == code_conditions(list(reversed(items)))
    assert current_conditions(plan, items) is None  # the plan built at triage is already current
    texts = " ".join(c.text for c in first)
    assert api.clock().isoformat()[:16] not in texts  # no "now" in the text


def test_a_regenerated_plan_is_stable_and_never_regenerated_again():
    api, _ = guided_api(live=False)
    incident_id, plan = hero_plan(api)
    old = make_old(api, plan, [c for c in plan.conditions if c.condition_id != INFERRED_CONDITION_ID])
    assert approve(api, old).status_code == 409
    regenerated = current_plan(api, plan.remediation_id)
    orch = api.container.orchestrator_for_incident(incident_id)
    for _ in range(3):
        api.clock.advance(60)
        assert orch._regenerate_if_outdated(plan.remediation_id) is False
    again = current_plan(api, plan.remediation_id)
    assert again.plan_version == regenerated.plan_version
    assert compute_plan_hash(again) == compute_plan_hash(regenerated)
    assert {c.condition_id: c.text for c in regenerated.conditions} == {c.condition_id: c.text for c in plan.conditions}
    assert approve(api, again).status_code == 200  # one 409, then a normal approval: no loop


def test_the_409_says_exactly_what_changed():
    api, _ = guided_api(live=False)
    incident_id, plan = hero_plan(api)
    new_text = {c.condition_id: c.text for c in plan.conditions}[INFERRED_CONDITION_ID]

    missing = make_old(api, plan, [c for c in plan.conditions if c.condition_id != INFERRED_CONDITION_ID])
    detail = approve(api, missing).json()["detail"]
    assert f"version {missing.plan_version + 1}" in detail
    assert f"Added {INFERRED_CONDITION_ID}: {new_text}" in detail and "Changed" not in detail

    api2, _ = guided_api(live=False)
    _, plan2 = hero_plan(api2)
    worded = make_old(api2, plan2, [c.model_copy(update={"text": OLD_L1_TEXT}) if c.condition_id == INFERRED_CONDITION_ID
                                    else c for c in plan2.conditions])
    detail2 = approve(api2, worded).json()["detail"]
    assert f"Changed {INFERRED_CONDITION_ID}: was \"{OLD_L1_TEXT}\"" in detail2 and "Added" not in detail2

    revised = [e for e in api.container.audit_store.for_incident(incident_id)
               if e.event_type is AuditEventType.PLAN_REVISED][-1]
    assert revised.payload["changes"] == {"added": [INFERRED_CONDITION_ID], "changed": [], "removed": []}


def test_evidence_stored_before_digests_existed_fails_visibly(monkeypatch):
    """Legacy data: no EVIDENCE_STORED digest. The panel says so, never shows DIRECT, and approval says why."""
    from api.orchestrator import HealingOrchestrator

    monkeypatch.setattr(HealingOrchestrator, "_record_evidence_digests", lambda self, incident_id: None)
    api, _ = guided_api(live=False)
    _, plan = hero_plan(api)
    from tests.integration.test_guided_fix import card_of
    shown = card_of(api, plan.incident_id)["plan"]["cause_cleared"]
    assert shown and all(c["integrity"] == "NOT_RECORDED" and c["basis"] == "INFERRED" for c in shown)
    refused = approve(api, current_plan(api, plan.remediation_id))
    assert refused.status_code == 409
    assert "stored before digests were recorded" in refused.json()["detail"] and "re-run triage" in refused.json()["detail"]
    assert api.state.clears() == []


# ---------------------------------------------------------------- one read limit, stated the same everywhere


def test_one_read_limit_bounds_both_reads():
    assert airflow_adapter._LATER_TASK_READ_LIMIT == 25
    assert not hasattr(airflow_adapter, "_MAX_LATER_RUNS"), "a second, different limit must not exist"


def test_the_condition_text_states_the_same_limit():
    api, _ = guided_api(live=False)
    _, plan = hero_plan(api)
    text = {c.condition_id: c.text for c in plan.conditions}[INFERRED_CONDITION_ID]
    assert re.findall(r"at most (\d+)", text) == ["25"]


def test_spec_readme_and_compat_doc_state_25_and_no_other_limit():
    for name in ("SPEC.md", "README.md", "docs/airflow_compat.md"):
        text = (REPO / name).read_text(encoding="utf-8")
        assert re.search(r"at most 25 later runs", text, re.IGNORECASE), name
        assert not re.search(r"newest 10|limited to the newest \d+|only the newest \d+", text), name
