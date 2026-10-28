"""Phase 8, Y1: tests can never spend money; live LLM use needs every guard; caps are enforced inside the
provider wrapper; live results never overwrite MOCK results; provider keys never leak into outputs."""

import io
import json
import logging
import os
from types import SimpleNamespace

import anthropic
import httpx
import openai
import pytest

from agent.llm_budget import BudgetedProvider, BudgetLimits, LLMBudget, LLMBudgetExceeded, estimate_input_tokens
from agent.llm_provider import AnthropicProvider, LLMProvider, LLMRequest, LLMResponse, LLMUnavailableError, OpenAIProvider
from core.logging_setup import JsonFormatter
from core.models.enums import LLMMode
from evaluation import evaluator
from tests.api_helpers import build_api
from tests.conftest import LLM_SETTINGS_BLANKED

PLANTED_ANTHROPIC = "sk-ant-api03-PLANTEDfakeKEYforLEAKtest0123456789abcdefXYZ"
PLANTED_OPENAI = "sk-proj-PLANTEDfakeOPENAIkeyForLeakTest0123456789"
REQ = LLMRequest(role="planner", system="s" * 300, messages=[{"role": "user", "content": "u" * 300}])
LIMITS = dict(price_input_per_mtok=3.0, price_output_per_mtok=15.0, max_output_tokens=1000)


# ----------------------------------------------------------------------------- tests never spend money


def test_conftest_blanks_every_llm_key_and_the_live_opt_in():
    for name in LLM_SETTINGS_BLANKED:
        assert os.environ[name] == "", name
    assert os.environ["LLM_PROVIDER"] == "auto"


@pytest.mark.parametrize("make", [
    lambda: AnthropicProvider(),
    lambda: OpenAIProvider(model="m"),
    lambda: anthropic.Anthropic(api_key="x"),
    lambda: openai.OpenAI(api_key="x"),
    lambda: anthropic.AsyncAnthropic(api_key="x"),
    lambda: openai.AsyncOpenAI(api_key="x"),
])
def test_any_test_that_constructs_a_real_provider_fails(make):
    with pytest.raises(AssertionError, match="a test constructed a real"):
        make()


# ----------------------------------------------------------------------------- the budget wrapper


class Inner(LLMProvider):
    mode = LLMMode.LIVE
    model = "stub"

    def __init__(self, usage=(1000, 200), error: Exception | None = None):
        self.calls = 0
        self.usage, self.error = usage, error

    def generate(self, request):
        self.calls += 1
        if self.error:
            raise self.error
        return LLMResponse(text="{}", model="stub", input_tokens=self.usage[0], output_tokens=self.usage[1])


def budgeted(inner, **limits):
    return BudgetedProvider(inner, LLMBudget(BudgetLimits(**{**LIMITS, **limits})))


def test_call_cap_refuses_the_next_call_before_it_reaches_the_provider():
    inner = Inner()
    provider = budgeted(inner, max_calls=2, max_cost_usd=100)
    provider.generate(REQ)
    provider.generate(REQ)
    with pytest.raises(LLMBudgetExceeded, match="call cap"):
        provider.generate(REQ)
    assert inner.calls == 2 and provider.budget.exhausted and provider.budget.summary().refused == 1


def test_cost_cap_is_never_exceeded_by_reserving_the_worst_case_output():
    inner = Inner(usage=(1000, 1000))  # each call actually costs 0.003 + 0.015 = 0.018
    provider = budgeted(inner, max_calls=100, max_cost_usd=0.05)
    spent = []
    while True:
        try:
            provider.generate(REQ)
        except LLMBudgetExceeded:
            break
        spent.append(provider.budget.cost_usd)
    assert provider.budget.cost_usd <= 0.05 and inner.calls == len(spent) == 2
    with pytest.raises(LLMBudgetExceeded):  # exhausted for good: the run is aborted
        provider.generate(REQ)
    assert inner.calls == 2


def test_cost_uses_provider_reported_usage_and_falls_back_to_a_pessimistic_estimate():
    provider = budgeted(Inner(usage=(2000, 100)), max_calls=5, max_cost_usd=10)
    provider.generate(REQ)
    assert provider.budget.summary().cost_usd == pytest.approx((2000 * 3 + 100 * 15) / 1e6)
    unknown = budgeted(Inner(usage=(None, None)), max_calls=5, max_cost_usd=10)
    unknown.generate(REQ)
    assert unknown.budget.input_tokens == estimate_input_tokens(REQ) == 200  # 600 chars / 3


@pytest.mark.parametrize("error", [LLMUnavailableError("down"), RuntimeError("sdk surprise")])
def test_a_failed_call_is_still_counted_and_charged_its_input(error):
    provider = budgeted(Inner(error=error), max_calls=1, max_cost_usd=10)
    with pytest.raises(LLMUnavailableError):
        provider.generate(REQ)
    summary = provider.budget.summary()
    assert summary.calls == 1 and summary.input_tokens == 200 and summary.exhausted
    with pytest.raises(LLMBudgetExceeded):
        provider.generate(REQ)


def test_a_cap_too_small_for_one_call_refuses_the_first_call():
    inner = Inner()
    provider = budgeted(inner, max_calls=10, max_cost_usd=0.001)  # worst case of one call is ~0.0156
    with pytest.raises(LLMBudgetExceeded, match="cost cap"):
        provider.generate(REQ)
    assert inner.calls == 0


# ----------------------------------------------------------------------------- evaluator --live guards


FULL_ENV = {"ALLOW_LIVE_LLM": "true", "ANTHROPIC_API_KEY": PLANTED_ANTHROPIC, "LLM_PRICE_INPUT_PER_MTOK": "3",
            "LLM_PRICE_OUTPUT_PER_MTOK": "15", "ANTHROPIC_FALLBACKS": "off"}
FULL_ARGS = ["--live", "--i-accept-cost", "--max-calls", "3", "--max-cost-usd", "1", "--only", "S01"]


@pytest.fixture
def isolated_results(tmp_path, monkeypatch):
    monkeypatch.setattr(evaluator, "RESULTS_DIR", tmp_path)
    monkeypatch.setattr(evaluator, "RESULTS", tmp_path / "latest.json")
    return tmp_path


@pytest.fixture
def outbound(monkeypatch):
    """Records every HTTP request and every SDK client construction; nothing leaves the process."""
    sent, made = [], []

    def send(self, request, *args, **kwargs):
        sent.append(str(request.url))
        raise AssertionError(f"outbound request {request.url}")

    async def asend(self, request, *args, **kwargs):
        sent.append(str(request.url))
        raise AssertionError(f"outbound request {request.url}")

    monkeypatch.setattr(httpx.Client, "send", send)
    monkeypatch.setattr(httpx.AsyncClient, "send", asend)
    for module, name in ((anthropic, "Anthropic"), (openai, "OpenAI")):
        monkeypatch.setattr(module, name, lambda *a, _n=name, **k: made.append(_n))
    return SimpleNamespace(sent=sent, made=made)


@pytest.mark.parametrize("drop", ["ALLOW_LIVE_LLM", "--i-accept-cost", "--max-calls", "--max-cost-usd",
                                  "LLM_PRICE_INPUT_PER_MTOK", "LLM_PRICE_OUTPUT_PER_MTOK", "ANTHROPIC_API_KEY"])
def test_live_without_every_guard_exits_non_zero_with_zero_outbound_calls(drop, monkeypatch, isolated_results,
                                                                          outbound, capsys):
    for name, value in FULL_ENV.items():
        monkeypatch.setenv(name, "" if name == drop else value)
    args = list(FULL_ARGS)
    if drop in args:
        index = args.index(drop)
        del args[index:index + (1 if drop == "--i-accept-cost" else 2)]
    assert evaluator.main(args) == 2
    assert outbound.sent == [] and outbound.made == []
    assert list(isolated_results.iterdir()) == []  # neither a live file nor latest.json
    assert "--live refused (no LLM call was made)" in capsys.readouterr().err


def test_live_refuses_a_non_positive_cap(monkeypatch, isolated_results, outbound):
    for name, value in FULL_ENV.items():
        monkeypatch.setenv(name, value)
    assert evaluator.main(["--live", "--i-accept-cost", "--max-calls", "0", "--max-cost-usd", "1"]) == 2
    assert evaluator.main(["--live", "--i-accept-cost", "--max-calls", "3", "--max-cost-usd", "-1"]) == 2
    assert outbound.sent == [] and outbound.made == []


class StubAnthropic:
    """Stands in for anthropic.Anthropic: answers with usage, or raises a provided error."""

    instances: list["StubAnthropic"] = []

    def __init__(self, *, error=None, **kwargs):
        self.kwargs, self.created = kwargs, []
        self.error = error
        self.messages = SimpleNamespace(create=self._create)
        StubAnthropic.instances.append(self)

    def _create(self, **kwargs):
        self.created.append(kwargs)
        if self.error is not None:
            raise self.error
        return SimpleNamespace(content=[SimpleNamespace(type="text", text="not json")], stop_reason="end_turn",
                               model=kwargs["model"], usage=SimpleNamespace(input_tokens=1000, output_tokens=200))


def _stub_anthropic(monkeypatch, error=None):
    StubAnthropic.instances = []
    monkeypatch.setattr(anthropic, "Anthropic", lambda **kw: StubAnthropic(error=error, **kw))


def test_capped_live_run_aborts_at_the_cap_and_never_overwrites_mock_results(monkeypatch, isolated_results, capsys):
    for name, value in FULL_ENV.items():
        monkeypatch.setenv(name, value)
    _stub_anthropic(monkeypatch)
    rc = evaluator.main(["--live", "--i-accept-cost", "--max-calls", "1", "--max-cost-usd", "1", "--only", "S01,S16"])
    calls = sum(len(s.created) for s in StubAnthropic.instances)
    assert rc == 3 and calls == 1
    files = list(isolated_results.iterdir())
    assert len(files) == 1 and files[0].name.startswith("live_anthropic_") and files[0].suffix == ".json"
    result = json.loads(files[0].read_text(encoding="utf-8"))
    assert result["llm_mode"] == "LIVE" and result["provider"] == "anthropic"
    assert result["budget"]["calls"] == 1 and result["budget"]["exhausted"]
    assert result["budget"]["cost_usd"] == pytest.approx((1000 * 3 + 200 * 15) / 1e6)
    assert result["aborted"].startswith("stopped after S01") and [s["sid"] for s in result["scenarios"]] == ["S01"]
    assert all(s.kwargs["max_retries"] == 0 for s in StubAnthropic.instances)
    err = capsys.readouterr().err
    assert "estimated maximum spend $" in err and "estimated cost $0.0060 of cap $1.0000" in err and "ABORTED" in err
    assert not (isolated_results / "latest.json").exists()


# ----------------------------------------------------------------------------- planted keys never leak


@pytest.fixture
def captured_logs():
    """Every project logger writes JSON lines through JsonFormatter; capture exactly what they would print."""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    loggers = [logging.getLogger(name) for name in list(logging.Logger.manager.loggerDict)]
    loggers = [lg for lg in loggers if isinstance(lg, logging.Logger)] + [logging.getLogger()]
    for lg in loggers:
        lg.addHandler(handler)
    yield stream
    for lg in loggers:
        lg.removeHandler(handler)


def _key_error(cls, sdk_request_url: str, key: str):
    request = httpx.Request("POST", sdk_request_url)
    response = httpx.Response(400, request=request, json={"error": {"message": f"bad key {key}"}})
    return cls(message=f"Error code: 400 - invalid x-api-key {key}", response=response, body=None)


@pytest.mark.parametrize("provider_kind", ["anthropic", "openai"])
def test_provider_error_messages_never_carry_the_key(provider_kind, monkeypatch, captured_logs):
    monkeypatch.setenv("ANTHROPIC_API_KEY", PLANTED_ANTHROPIC)
    monkeypatch.setenv("OPENAI_API_KEY", PLANTED_OPENAI)
    if provider_kind == "anthropic":
        error = _key_error(anthropic.BadRequestError, "https://api.anthropic.com/v1/messages", PLANTED_ANTHROPIC)
        provider = AnthropicProvider(client=StubAnthropic(error=error), fallbacks=False)
    else:
        error = _key_error(openai.BadRequestError, "https://api.openai.com/v1/chat", PLANTED_OPENAI)
        provider = OpenAIProvider(model="m", client=SimpleNamespace(chat=SimpleNamespace(
            completions=SimpleNamespace(create=lambda **kw: (_ for _ in ()).throw(error)))))
    with pytest.raises(LLMUnavailableError) as raised:
        provider.generate(REQ)
    text = str(raised.value)
    assert "rejected the request" in text
    assert PLANTED_ANTHROPIC not in text and PLANTED_OPENAI not in text and "PLANTED" not in text
    logging.getLogger("agent.test").error("provider failed", exc_info=raised.value)
    logged = captured_logs.getvalue()
    assert logged and PLANTED_ANTHROPIC not in logged and PLANTED_OPENAI not in logged


def test_planted_keys_never_appear_in_logs_results_console_or_api(monkeypatch, isolated_results, capsys,
                                                                   captured_logs):
    for name, value in FULL_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("OPENAI_API_KEY", PLANTED_OPENAI)
    error = _key_error(anthropic.BadRequestError, "https://api.anthropic.com/v1/messages", PLANTED_ANTHROPIC)
    _stub_anthropic(monkeypatch, error=error)
    evaluator.main(["--live", "--i-accept-cost", "--max-calls", "4", "--max-cost-usd", "1", "--only", "S01"])
    console = capsys.readouterr()
    outputs = {"stdout": console.out, "stderr": console.err, "logs": captured_logs.getvalue()}
    outputs.update({f.name: f.read_text(encoding="utf-8") for f in isolated_results.iterdir()})
    assert any(name.startswith("live_") for name in outputs)

    # The API and the data the UI renders: health, settings, a full triage report, solution card and audit trail.
    # The provider is a budgeted Anthropic provider whose (stub) SDK fails with the key in its error text, and
    # the failure payload itself carries the key.
    failing = BudgetedProvider(AnthropicProvider(client=StubAnthropic(error=error), fallbacks=False),
                               LLMBudget(BudgetLimits(max_calls=20, max_cost_usd=5, **LIMITS)))
    # SPEC B3: this pipeline has no Airflow connection, so the model is reached only with this consent
    api = build_api(env={"ANTHROPIC_API_KEY": PLANTED_ANTHROPIC, "OPENAI_API_KEY": PLANTED_OPENAI,
                         "LLM_CONSENT_WITHOUT_CONNECTION": "true"}, provider=failing)
    assert api.register().status_code == 201
    triage = api.triage(exception=f"boom {PLANTED_ANTHROPIC}")
    assert triage.status_code == 201, triage.text
    incident = triage.json()["incident_id"]
    assert failing.budget.calls >= 1  # the provider really was called (and failed)
    outputs["triage"] = triage.text
    outputs["health"] = api.client.get("/health").text
    for path in ("/settings", f"/triage/{incident}", f"/incidents/{incident}/solution", f"/incidents/{incident}/audit",
                 f"/incidents/{incident}/progress", "/reports"):
        response = api.get(path)
        assert response.status_code == 200, (path, response.text)
        outputs[path] = response.text
    outputs["logs_after_api"] = captured_logs.getvalue()
    for name, text in outputs.items():
        assert PLANTED_ANTHROPIC not in text, name
        assert PLANTED_OPENAI not in text, name
