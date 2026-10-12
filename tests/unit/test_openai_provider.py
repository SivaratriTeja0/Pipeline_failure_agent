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


@pytest.mark.parametrize("env, backend", [
    ({}, None),
    ({"OPENAI_API_KEY": "x", "OPENAI_MODEL": "m"}, "openai"),
    ({"ANTHROPIC_API_KEY": "x"}, "anthropic"),
    ({"ANTHROPIC_API_KEY": "x", "OPENAI_API_KEY": "y", "OPENAI_MODEL": "m"}, "anthropic"),  # auto prefers Anthropic
    ({"LLM_PROVIDER": "openai", "ANTHROPIC_API_KEY": "x", "OPENAI_API_KEY": "y", "OPENAI_MODEL": "m"}, "openai"),
])
def test_backend_selection(env, backend):
    settings = Settings.from_env(env)
    validate_startup(settings)
    assert settings.llm_backend == backend and settings.llm_mode_is_mock is (backend is None)


@pytest.mark.parametrize("env, message", [
    ({"LLM_PROVIDER": "openai"}, "requires OPENAI_API_KEY"),
    ({"LLM_PROVIDER": "anthropic"}, "requires ANTHROPIC_API_KEY"),
    ({"OPENAI_API_KEY": "x"}, "OPENAI_MODEL"),
])
def test_startup_refuses_incomplete_llm_configuration(env, message):
    with pytest.raises(ConfigurationError, match=message):
        validate_startup(Settings.from_env(env))


def test_unknown_llm_provider_is_a_configuration_error():
    with pytest.raises(ConfigurationError):
        Settings.from_env({"LLM_PROVIDER": "gemini"})


def test_build_provider_dispatch(monkeypatch):
    monkeypatch.setenv("OPENAI_MODEL", "m")
    monkeypatch.setenv("OPENAI_API_KEY", "test-not-a-real-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-not-a-real-key")
    assert isinstance(build_provider("openai", []), OpenAIProvider)
    assert isinstance(build_provider("anthropic", []), AnthropicProvider)
    assert isinstance(build_provider(None, ["{}"]), MockLLMProvider)
