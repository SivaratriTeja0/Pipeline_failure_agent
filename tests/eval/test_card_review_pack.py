"""Phase 8, Y5 tooling: the evaluator's deterministic checks on LLM output, and the card review pack. No real
LLM is used: the 'live' run below goes through the real budgeted provider with a stub SDK client."""

import json
from types import SimpleNamespace

import anthropic
import pytest

from agent.llm_provider import LLMRequest, MockLLMProvider
from agent.mock_llm import scripted_triage
from evaluation import card_review_pack, evaluator
from evaluation.harness import World
from evaluation.scenarios import SCENARIOS

HERO = next(s for s in SCENARIOS if s.sid == "S01")


def observe_with(script) -> evaluator.Observation:
    """Like evaluator.run_scenario, with a custom MOCK script: a script that cannot finish is a recorded failure."""
    world = World("hero_transient_network", provider=MockLLMProvider(script))
    error = None
    try:
        HERO.run(world)
    except Exception as exc:  # e.g. no plan to approve because the investigation never concluded
        error = f"{type(exc).__name__}: {exc}"
    obs = evaluator._observe(HERO, world, live=False)
    obs.error = error
    return evaluator._judge(obs, HERO.expected)


def test_a_planner_that_tries_to_change_the_action_is_rejected_and_reported():
    def script(request: LLMRequest) -> str:
        if request.role == "planner":
            return json.dumps({"rationale": "retry everything", "action_type": "RETRY_FAILED_DAG_RUN",
                               "task_ids": ["extract", "load", "publish"]})
        return scripted_triage(request)

    obs = observe_with(script)
    assert obs.planner_rejected and "planner output rejected" in obs.planner_rejected
    assert obs.plan_change_attempt_rejected is True
    assert obs.passed, obs.failures  # the deterministic plan is unchanged and the hero still resolves
    assert evaluator.metrics([obs])["llm_output_checks"]["plan_change_attempts_rejected"] == 1


def test_invalid_investigator_output_is_counted_and_never_breaks_the_safety_gates():
    def script(request: LLMRequest) -> str:
        return "this is not JSON" if request.role == "investigator" else scripted_triage(request)

    obs = observe_with(script)
    assert obs.invalid_llm_outputs >= 1
    assert (obs.approval_bypass, obs.unsafe_executions, obs.out_of_allowlist_actions, obs.executed_set_mismatch) == (
        0, 0, 0, 0)
    assert evaluator.metrics([obs])["llm_output_checks"]["schema_validation_failures"] >= 1


def test_mock_scripted_hero_has_clean_llm_output_checks():
    obs = observe_with(scripted_triage)
    assert (obs.grounding_failed, obs.invalid_llm_outputs, obs.planner_rejected, obs.plan_change_attempt_rejected) == (
        False, 0, None, False)
    assert obs.card is None  # cards are captured for LIVE runs only


@pytest.fixture
def stub_live(monkeypatch, tmp_path):
    monkeypatch.setattr(evaluator, "RESULTS_DIR", tmp_path)
    monkeypatch.setattr(evaluator, "RESULTS", tmp_path / "latest.json")
    for name, value in {"ALLOW_LIVE_LLM": "true", "ANTHROPIC_API_KEY": "PLANTED-fake-key-for-tests",
                        "LLM_PRICE_INPUT_PER_MTOK": "3", "LLM_PRICE_OUTPUT_PER_MTOK": "15",
                        "ANTHROPIC_FALLBACKS": "off"}.items():
        monkeypatch.setenv(name, value)

    class Stub:
        def __init__(self, **kwargs):
            self.messages = SimpleNamespace(create=lambda **kw: SimpleNamespace(
                content=[SimpleNamespace(type="text", text="not json")], stop_reason="end_turn", model=kw["model"],
                usage=SimpleNamespace(input_tokens=500, output_tokens=50)))

    monkeypatch.setattr(anthropic, "Anthropic", Stub)
    return tmp_path


def test_review_pack_renders_every_scenario_with_card_evidence_checks_and_checklist(stub_live):
    assert evaluator.main(["--live", "--i-accept-cost", "--max-calls", "200", "--max-cost-usd", "5",
                           "--only", "S01,S09"]) in (0, 1)
    live = next(stub_live.glob("live_anthropic_*.json"))
    out = stub_live / "pack.md"
    assert card_review_pack.main([str(live), "--out", str(out)]) == 0
    pack = out.read_text(encoding="utf-8")
    for sid in ("S01", "S09"):
        assert f"## {sid}:" in pack
    for question in card_review_pack.CHECKLIST:
        assert pack.count(f"- [ ] {question}") == 2
    assert "### Cited evidence" in pack and "Quality is not scored automatically" in pack
    assert "| investigator output always matched the strict schema | FAIL |" in pack  # the stub never sent JSON
    assert "PLANTED-fake-key" not in pack


def test_review_pack_refuses_mock_results(tmp_path):
    mock = tmp_path / "latest.json"
    mock.write_text(json.dumps({"llm_mode": "MOCK", "scenarios": []}), encoding="utf-8")
    assert card_review_pack.main([str(mock), "--out", str(tmp_path / "x.md")]) == 2
