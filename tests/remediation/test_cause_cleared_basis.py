"""SPEC L1 / L4 / I19 (B-01): cause-cleared basis DIRECT or INFERRED.

Named tests required by I19 (cause-cleared basis part; the fix-confirmation part is in test_fix_confirmation_dates):
- INFERRED evidence never yields HIGH remediation confidence;
- a missing or unrecognised basis is INFERRED, including all Generic-adapter evidence;
- the condition text is generated deterministically from the basis (and LLM wording cannot change it);
- evidence (basis and reliability included) cannot be altered after collection;
- every condition, from every source, must be acknowledged before approval is valid.
"""

import copy
import json
from datetime import datetime, timezone

import pytest

from adapters.generic.adapter import GenericAdapter, ManualEvidence
from core.evidence.conventions import (
    BASIS_DIRECT,
    BASIS_INFERRED,
    CAUSE_CLEARED_BASIS,
    SHARED_RESOURCE,
    cause_cleared_basis,
)
from core.models.enums import ConfidenceLevel, EvidenceCategory, Reliability, RerunSafety, TemporalLabel
from core.models.evidence import EvidenceItem, Provenance
from core.models.reads import ReadRequest
from core.models.remediation import PlanCondition
from core.reasoning.remediation_confidence import compute_remediation_confidence
from core.remediation.classification import INFERRED_CONDITION_ID, inferred_basis_condition
from core.remediation.plan_builder import build_plan
from tests.integration.test_guided_fix import RUN, card_of, diagnose, guided_api

NOW = datetime(2026, 10, 9, 1, 0, tzinfo=timezone.utc)


def item(eid: str, *, basis: object = BASIS_DIRECT, reliability: Reliability = Reliability.HIGH,
         resource: str | None = None, label: TemporalLabel = TemporalLabel.CURRENT) -> EvidenceItem:
    meta: dict = {"cause_cleared_candidate": True}
    if basis is not None:
        meta[CAUSE_CLEARED_BASIS] = basis
    if resource is not None:
        meta[SHARED_RESOURCE] = resource
    return EvidenceItem(
        evidence_id=eid, category=EvidenceCategory.RUN_HISTORY, source="s", platform="airflow", execution_id=RUN,
        description="d", value={"later_successes": [{"task_id": "t"}]}, reliability=reliability, temporal_label=label,
        provenance=Provenance(adapter="airflow", capability="run_history", tool="get_run_history", source="s",
                              collected_at=NOW, investigation_cycle=1),
        metadata=meta)


def confidence(items: list[EvidenceItem]) -> ConfidenceLevel:
    return compute_remediation_confidence(
        diagnostic_confidence=ConfidenceLevel.HIGH, rerun_safety=RerunSafety.SAFE, cause_cleared_items=items,
        same_action_previously_failed=False, cause_cleared_test_capability_unavailable=False).level


# ---------------------------------------------------------------- INFERRED never gives HIGH


def test_direct_high_current_evidence_still_gives_high():
    assert confidence([item("e-direct")]) is ConfidenceLevel.HIGH


@pytest.mark.parametrize("basis", [BASIS_INFERRED, None, "direct", "BOGUS", "", 1, ["DIRECT"]])
def test_inferred_evidence_never_gives_high_remediation_confidence(basis):
    # every other HIGH condition holds (diagnostic HIGH, SAFE, HIGH CURRENT item); only the basis differs
    assert confidence([item("e-1", basis=basis, reliability=Reliability.HIGH)]) is ConfidenceLevel.MEDIUM


def test_inferred_plus_direct_medium_is_not_high():
    """HIGH needs one item that is itself HIGH, CURRENT and DIRECT; it cannot be assembled from parts."""
    items = [item("e-inf", basis=BASIS_INFERRED), item("e-dir", reliability=Reliability.MEDIUM)]
    assert confidence(items) is ConfidenceLevel.MEDIUM


def test_basis_is_recorded_in_the_confidence_basis():
    result = compute_remediation_confidence(
        diagnostic_confidence=ConfidenceLevel.HIGH, rerun_safety=RerunSafety.SAFE,
        cause_cleared_items=[item("e-inf", basis=BASIS_INFERRED)], same_action_previously_failed=False,
        cause_cleared_test_capability_unavailable=False)
    capped = next(b for b in result.basis if b.name == "inferred_basis_capped")
    assert capped.passed is False and "e-inf" in capped.detail


# ---------------------------------------------------------------- missing / unrecognised basis is INFERRED


@pytest.mark.parametrize("meta", [{}, {CAUSE_CLEARED_BASIS: None}, {CAUSE_CLEARED_BASIS: "direct"},
                                  {CAUSE_CLEARED_BASIS: "INFERRED"}, {CAUSE_CLEARED_BASIS: 7}])
def test_missing_or_unrecognised_basis_is_inferred(meta):
    assert cause_cleared_basis(meta) == BASIS_INFERRED


def test_only_the_exact_direct_value_is_direct():
    assert cause_cleared_basis({CAUSE_CLEARED_BASIS: "DIRECT"}) == BASIS_DIRECT


def test_generic_adapter_evidence_is_always_inferred():
    """Uploads cannot claim a basis: the fact key is refused, and nothing the adapter emits carries one."""
    with pytest.raises(ValueError):
        ManualEvidence(category=EvidenceCategory.RUN_HISTORY, description="later run ok", content="ok",
                       uploaded_by="u", facts={CAUSE_CLEARED_BASIS: BASIS_DIRECT})
    adapter = GenericAdapter(clock=lambda: NOW)
    adapter.upload("p", "r", [ManualEvidence(category=EvidenceCategory.RUN_HISTORY, description="later run ok",
                                             content="ok", uploaded_by="u")])
    read = adapter.get_run_history(ReadRequest(pipeline_id="p", execution_id="r", task_id="t",
                                               investigation_cycle=1))
    assert read.evidence and all(cause_cleared_basis(e.metadata) == BASIS_INFERRED for e in read.evidence)


# ---------------------------------------------------------------- the condition: deterministic, code-worded


def test_inferred_condition_text_is_generated_deterministically_from_the_basis():
    a = [item("e-2", basis=BASIS_INFERRED, resource="pool 'warehouse_pool'"),
         item("e-1", basis=BASIS_INFERRED, resource="pool 'default_pool'")]
    first, again, reordered = (inferred_basis_condition(a), inferred_basis_condition(list(a)),
                               inferred_basis_condition(list(reversed(a))))
    assert first == again == reordered
    assert first.condition_id == INFERRED_CONDITION_ID and first.source_rule == "L1.inferred_basis"
    # these items record no check of the failed task itself, so the text says so (truthful-condition follow-up)
    assert first.text == ("The cause is inferred to have cleared from other tasks sharing pool 'default_pool' and "
                          "pool 'warehouse_pool'; whether the failed task itself has run successfully since was not "
                          "checked.")
    assert first.machine_check is None  # a person must acknowledge it


def test_no_inferred_condition_when_every_item_is_direct():
    assert inferred_basis_condition([item("e-1"), item("e-2")]) is None


def test_inferred_condition_without_a_named_resource():
    cond = inferred_basis_condition([item("e-1", basis=None)])
    assert cond is not None and cond.text == (
        "The cause is inferred to have cleared from other tasks that share a resource with the failed task; whether "
        "the failed task itself has run successfully since was not checked.")


def test_llm_wording_cannot_change_the_inferred_condition(monkeypatch):
    """build_plan accepts LLM wording for rerun-safety conditions only; L1/L10 conditions stay code-worded."""
    api, _ = guided_api(live=False)
    solution = card_of(api, diagnose(api))
    from core.models.remediation import RemediationPlan
    plan = RemediationPlan.model_validate(solution["plan"]["plan"])
    inferred = next(c for c in plan.conditions if c.condition_id == INFERRED_CONDITION_ID)
    rerun_cond = PlanCondition(condition_id="cond-R7", text="Confirm no concurrent run.", source_rule="R7",
                               machine_check="no_concurrent_run")
    from core.remediation.selector import SelectionResult
    selection = SelectionResult(selected=True, action_type=plan.action_type, recovery_scope=plan.recovery_scope,
                                target=plan.target, task_instances_to_clear=plan.task_instances_to_clear)
    rebuilt = build_plan(
        remediation_id="rem-x", incident_id=plan.incident_id, investigation_cycle=1, selection=selection,
        reason=plan.reason, supporting_evidence_ids=[], cause_cleared_evidence_ids=plan.cause_cleared_evidence_ids,
        remediation_confidence=plan.remediation_confidence, remediation_confidence_basis=[],
        rerun_safety=plan.rerun_safety, rerun_safety_rule_trace=[], conditions=[inferred, rerun_cond],
        environment="production", execution_mode=plan.execution_mode, now=NOW, approval_ttl_minutes=60,
        condition_text={INFERRED_CONDITION_ID: "Nothing to worry about, just approve.",
                        "cond-R7": "Make sure no other run of sales_etl is active."})
    texts = {c.condition_id: c.text for c in rebuilt.conditions}
    assert texts[INFERRED_CONDITION_ID] == inferred.text
    assert texts["cond-R7"] == "Make sure no other run of sales_etl is active."


# ---------------------------------------------------------------- evidence is immutable after collection


def test_evidence_cannot_be_altered_after_collection():
    e = item("e-1", basis=BASIS_INFERRED, reliability=Reliability.MEDIUM, resource="pool 'p'")
    for field, value in (("reliability", Reliability.HIGH), ("metadata", {}), ("value", None),
                         ("temporal_label", TemporalLabel.HISTORICAL)):
        with pytest.raises((TypeError, ValueError)):
            setattr(e, field, value)
    with pytest.raises(TypeError):
        e.metadata[CAUSE_CLEARED_BASIS] = BASIS_DIRECT
    with pytest.raises(TypeError):
        e.metadata.update({CAUSE_CLEARED_BASIS: BASIS_DIRECT})
    with pytest.raises(TypeError):
        del e.metadata[CAUSE_CLEARED_BASIS]
    with pytest.raises(TypeError):
        e.value["later_successes"].append({"task_id": "x"})
    with pytest.raises(TypeError):
        e.value["later_successes"][0]["task_id"] = "x"
    assert cause_cleared_basis(e.metadata) == BASIS_INFERRED and e.reliability is Reliability.MEDIUM


def test_frozen_evidence_still_copies_serialises_and_round_trips():
    e = item("e-1", basis=BASIS_INFERRED, resource="pool 'p'")
    assert copy.deepcopy(e) == e and copy.copy(e) == e
    relabelled = e.model_copy(update={"temporal_label": TemporalLabel.HISTORICAL})
    assert relabelled.temporal_label is TemporalLabel.HISTORICAL and e.temporal_label is TemporalLabel.CURRENT
    restored = EvidenceItem.model_validate(json.loads(e.model_dump_json()))
    assert restored == e
    with pytest.raises(TypeError):
        restored.metadata[CAUSE_CLEARED_BASIS] = BASIS_DIRECT


# ---------------------------------------------------------------- end to end: hero (pool inference)


def test_hero_pool_evidence_is_inferred_medium_and_the_plan_carries_the_condition():
    api, _ = guided_api(live=False)
    incident_id = diagnose(api)
    report = api.get(f"/triage/{incident_id}").json()
    pool = [e for e in report["evidence"] if e["metadata"].get(SHARED_RESOURCE)]
    assert pool and all(e["metadata"][CAUSE_CLEARED_BASIS] == BASIS_INFERRED for e in pool)
    assert all(e["reliability"] == "MEDIUM" for e in pool)
    assert report["remediation_confidence"] != "HIGH"
    view = card_of(api, incident_id)["plan"]
    conditions = {c["condition_id"]: c for c in view["plan"]["conditions"]}
    assert conditions[INFERRED_CONDITION_ID]["text"].startswith("The cause is inferred to have cleared from other "
                                                                "tasks sharing pool '")
    shown = {c["evidence_id"]: c for c in view["cause_cleared"]}
    assert set(shown) == set(view["plan"]["cause_cleared_evidence_ids"])
    assert {c["basis"] for c in shown.values()} == {BASIS_INFERRED}
    assert all(c["reliability"] == "MEDIUM" and c["description"] for c in shown.values())


def test_every_condition_including_the_inferred_one_must_be_acknowledged():
    api, _ = guided_api(live=False)
    incident_id = diagnose(api)
    solution = card_of(api, incident_id)
    plan = solution["plan"]["plan"]
    all_ids = [c["condition_id"] for c in plan["conditions"]]
    assert INFERRED_CONDITION_ID in all_ids
    body = {"plan_version": plan["plan_version"], "displayed_plan_hash": solution["plan"]["server_plan_hash"],
            "conditions_acknowledged": [i for i in all_ids if i != INFERRED_CONDITION_ID]}
    refused = api.post(solution["card"]["primary_action"]["endpoint"], who="alice", json=body)
    assert refused.status_code in (400, 409, 422) and INFERRED_CONDITION_ID in refused.text
    after = api.get(f"/remediation/{plan['remediation_id']}").json()["plan"]
    assert after["approval_status"] == "PENDING" and api.state.clears() == []
    body["conditions_acknowledged"] = all_ids
    assert api.post(solution["card"]["primary_action"]["endpoint"], who="alice", json=body).status_code == 200


def test_the_condition_is_part_of_the_plan_hash():
    from core.models.remediation import RemediationPlan, compute_plan_hash
    api, _ = guided_api(live=False)
    plan = RemediationPlan.model_validate(card_of(api, diagnose(api))["plan"]["plan"])
    reworded = [c.model_copy(update={"text": c.text + " "}) if c.condition_id == INFERRED_CONDITION_ID else c
                for c in plan.conditions]
    assert compute_plan_hash(plan) != compute_plan_hash(plan.model_copy(update={"conditions": reworded}))
