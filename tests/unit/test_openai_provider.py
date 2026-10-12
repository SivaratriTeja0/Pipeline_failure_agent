"""OpenAI provider (stub client, no network) and LLM_PROVIDER selection / startup validation."""

from types import SimpleNamespace

import httpx2
import openai
import pytest

from agent.llm_provider import (
    AnthropicProvider,
    LLMRequest,
    LLMUnavailableError,
    MockLLMProvider,
    OpenAIProvider,
    build_provider,
)
from core.config import ConfigurationError, Settings, validate_startup
from core.models import LLMMode

REQ = LLMRequest(role="planner", system="sys", messages=[{"role": "user", "content": "hi"}])


class StubCompletions:
    def __init__(self, response=None, error=None):
        self.response, self.error, self.calls = response, error, []

    def create(self, **kwargs):
        self.calls.append(kwargs)
        if self.error:
            raise self.error
        return self.response


def stub(response=None, error=None):
    completions = StubCompletions(response, error)
    return SimpleNamespace(chat=SimpleNamespace(completions=completions)), completions


def completion(text="{}", finish="stop", refusal=None, choices=True):
    message = SimpleNamespace(content=text, refusal=refusal)
    return SimpleNamespace(model="stub-model-2026",
                           choices=[SimpleNamespace(message=message, finish_reason=finish)] if choices else [])


def test_returns_text_sends_system_first_and_no_sampling_overrides(monkeypatch):
    monkeypatch.setenv("OPENAI_MODEL", "stub-model")
    client, calls = stub(completion('{"ok": 1}'))
    provider = OpenAIProvider(client=client)
    out = provider.generate(REQ)
    assert out.text == '{"ok": 1}' and out.model == "stub-model-2026" and provider.mode is LLMMode.LIVE
    sent = calls.calls[0]
    assert sent["model"] == "stub-model" and sent["max_completion_tokens"] == 16000
    assert sent["messages"] == [{"role": "system", "content": "sys"}, {"role": "user", "content": "hi"}]
    assert "temperature" not in sent and "tools" not in sent  # text only; the model is offered no tools


def test_model_is_required(monkeypatch):
    monkeypatch.delenv("OPENAI_MODEL", raising=False)
    with pytest.raises(ValueError, match="OPENAI_MODEL"):
        OpenAIProvider(client=stub()[0])


@pytest.mark.parametrize("response", [
    completion(finish="length"), completion(finish="content_filter"), completion(refusal="no"),
    completion(choices=False),
])
def test_truncation_filter_refusal_and_empty_are_failures(response):
    client, _ = stub(response)
    with pytest.raises(LLMUnavailableError):
        OpenAIProvider(model="m", client=client).generate(REQ)


def _status(cls, code):
    request = httpx2.Request("POST", "https://api.openai.com/v1/chat/completions")
    return cls("boom", response=httpx2.Response(code, request=request), body=None)


@pytest.mark.parametrize("error", [
    _status(openai.AuthenticationError, 401), _status(openai.RateLimitError, 429),
    _status(openai.BadRequestError, 400), _status(openai.InternalServerError, 500),
    openai.APIConnectionError(request=httpx2.Request("POST", "https://api.openai.com")),
])
def test_sdk_errors_become_llm_unavailable(error):
    client, _ = stub(error=error)
    with pytest.raises(LLMUnavailableError):
        OpenAIProvider(model="m", client=client).generate(REQ)


# Phase 8, Y1: a real provider needs the explicit opt-in plus caps and prices.
LIVE_OPT_IN = {"ALLOW_LIVE_LLM": "true", "LLM_MAX_CALLS": "5", "LLM_MAX_COST_USD": "0.5",
               "LLM_PRICE_INPUT_PER_MTOK": "3", "LLM_PRICE_OUTPUT_PER_MTOK": "15"}


@pytest.mark.parametrize("env, backend", [
    ({}, None),
    ({"OPENAI_API_KEY": "x", "OPENAI_MODEL": "m", **LIVE_OPT_IN}, "openai"),
    ({"ANTHROPIC_API_KEY": "x", **LIVE_OPT_IN}, "anthropic"),
    ({"ANTHROPIC_API_KEY": "x", "OPENAI_API_KEY": "y", "OPENAI_MODEL": "m", **LIVE_OPT_IN}, "anthropic"),  # auto prefers Anthropic
    ({"LLM_PROVIDER": "openai", "ANTHROPIC_API_KEY": "x", "OPENAI_API_KEY": "y", "OPENAI_MODEL": "m", **LIVE_OPT_IN},
     "openai"),
    # keys alone never select a real model: without ALLOW_LIVE_LLM=true it is the MOCK
    ({"OPENAI_API_KEY": "x", "OPENAI_MODEL": "m"}, None),
    ({"ANTHROPIC_API_KEY": "x"}, None),
    ({"ANTHROPIC_API_KEY": "x", **LIVE_OPT_IN, "ALLOW_LIVE_LLM": "false"}, None),
])
def test_backend_selection(env, backend):
    settings = Settings.from_env(env)
    validate_startup(settings)
    assert settings.llm_backend == backend and settings.llm_mode_is_mock is (backend is None)


@pytest.mark.parametrize("env, message", [
    ({"LLM_PROVIDER": "openai"}, "requires OPENAI_API_KEY"),
    ({"LLM_PROVIDER": "anthropic"}, "requires ANTHROPIC_API_KEY"),
    ({"OPENAI_API_KEY": "x", **LIVE_OPT_IN}, "OPENAI_MODEL"),
    ({"LLM_PROVIDER": "anthropic", "ANTHROPIC_API_KEY": "x"}, "requires ALLOW_LIVE_LLM=true"),
    ({"ANTHROPIC_API_KEY": "x", "ALLOW_LIVE_LLM": "true"}, "LLM_MAX_CALLS"),
    ({"ANTHROPIC_API_KEY": "x", **LIVE_OPT_IN, "LLM_PRICE_OUTPUT_PER_MTOK": ""}, "LLM_PRICE_OUTPUT_PER_MTOK"),
    ({"ANTHROPIC_API_KEY": "x", **LIVE_OPT_IN, "LLM_MAX_COST_USD": ""}, "LLM_MAX_COST_USD"),
])
def test_startup_refuses_incomplete_llm_configuration(env, message):
    with pytest.raises(ConfigurationError, match=message):
        validate_startup(Settings.from_env(env))


def test_unknown_llm_provider_is_a_configuration_error():
    with pytest.raises(ConfigurationError):
        Settings.from_env({"LLM_PROVIDER": "gemini"})


def test_build_provider_dispatch(monkeypatch):
    """A real backend is always wrapped in the budget, its SDK client never retries on its own, and the output
    allowance comes from the budget. The SDK clients are replaced by recording stubs (conftest forbids real ones)."""
    import anthropic

    from agent.llm_budget import BudgetedProvider, BudgetLimits, LLMBudget

    made = []

    def recording(sdk):
        class Client:
            def __init__(self, **kwargs):
                made.append((sdk, kwargs))
        return Client

    monkeypatch.setattr(openai, "OpenAI", recording("openai"))
    monkeypatch.setattr(anthropic, "Anthropic", recording("anthropic"))
    monkeypatch.setenv("OPENAI_MODEL", "m")
    budget = LLMBudget(BudgetLimits(max_calls=3, max_cost_usd=0.1, price_input_per_mtok=1, price_output_per_mtok=2,
                                    max_output_tokens=700))
    for backend, cls in (("openai", OpenAIProvider), ("anthropic", AnthropicProvider)):
        provider = build_provider(backend, [], budget)
        assert isinstance(provider, BudgetedProvider) and isinstance(provider.inner, cls)
        assert provider.inner._max_tokens == 700
    assert [(sdk, kw["max_retries"]) for sdk, kw in made] == [("openai", 0), ("anthropic", 0)]
    assert isinstance(build_provider(None, ["{}"]), MockLLMProvider)
    with pytest.raises(ValueError, match="requires an LLMBudget"):
        build_provider("anthropic", [])
