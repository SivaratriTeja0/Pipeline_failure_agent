"""LLM providers. The LLM only ever returns text; callers parse it into strict schemas.

- ``AnthropicProvider``: Claude via the official ``anthropic`` SDK. Model from ANTHROPIC_MODEL
  (default ``claude-opus-5-5``). Server-side refusal fallbacks are enabled by default
  (``fallbacks="default"``); set ANTHROPIC_FALLBACKS=off to disable them.
- ``OpenAIProvider``: OpenAI models via the official ``openai`` SDK (Chat Completions). Model from
  OPENAI_MODEL (required; there is no default model name).
- ``MockLLMProvider``: scripted, deterministic, clearly labeled MOCK output. Used whenever no
  API key is configured. Mock scores validate plumbing only, not diagnostic accuracy.

Whichever provider is used, it receives only sanitized, masked, delimited evidence and returns text
that is parsed into strict schemas; it never selects or performs an action (spec Rules 2 and 8).
"""

import os
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from typing import Any, Literal

from pydantic import BaseModel, Field

from core.logging_setup import get_logger
from core.models.enums import LLMMode

_log = get_logger(__name__)

DEFAULT_MODEL = "claude-opus-5-5"
MOCK_LABEL = "MOCK LLM (scripted output, not a real model)"

Role = Literal["investigator", "planner", "solution"]


class LLMRequest(BaseModel):
    role: Role
    system: str
    messages: list[dict[str, str]]
    # Structured view of the same context. Ignored by real models; used by the scripted mock.
    context: dict[str, Any] = Field(default_factory=dict)


class LLMResponse(BaseModel):
    text: str
    model: str
    stop_reason: str | None = None


class LLMUnavailableError(RuntimeError):
    """The provider could not produce a response (network, auth, rate limit, refusal)."""


class LLMProvider(ABC):
    mode: LLMMode
    model: str

    @abstractmethod
    def generate(self, request: LLMRequest) -> LLMResponse:
        """Return the model's raw text response, or raise LLMUnavailableError."""


class AnthropicProvider(LLMProvider):
    mode = LLMMode.LIVE

    def __init__(
        self,
        *,
        model: str | None = None,
        client: Any | None = None,
        max_tokens: int = 16000,
        timeout_seconds: float = 120.0,
        fallbacks: bool | None = None,
    ) -> None:
        self.model = model or os.environ.get("ANTHROPIC_MODEL") or DEFAULT_MODEL
        if fallbacks is None:
            fallbacks = os.environ.get("ANTHROPIC_FALLBACKS", "default").strip().lower() != "off"
        self._fallbacks = fallbacks
        self._max_tokens = max_tokens
        if client is None:
            import anthropic

            client = anthropic.Anthropic(timeout=timeout_seconds, max_retries=2)
        self._client = client

    def generate(self, request: LLMRequest) -> LLMResponse:
        import anthropic

        kwargs: dict[str, Any] = {
            "model": self.model,
            "max_tokens": self._max_tokens,
            "system": request.system,
            "messages": request.messages,
        }
        try:
            if self._fallbacks:
                response = self._client.beta.messages.create(
                    betas=["server-side-fallback-2026-07-01"], fallbacks="default", **kwargs
                )
            else:
                response = self._client.messages.create(**kwargs)
        except anthropic.AuthenticationError as exc:
            raise LLMUnavailableError("Anthropic authentication failed") from exc
        except anthropic.RateLimitError as exc:
            raise LLMUnavailableError("Anthropic rate limit") from exc
        except anthropic.BadRequestError as exc:
            raise LLMUnavailableError(f"Anthropic rejected the request: {exc.message}") from exc
        except anthropic.APIStatusError as exc:
            raise LLMUnavailableError(f"Anthropic API error {exc.status_code}") from exc
        except anthropic.APIConnectionError as exc:  # includes APITimeoutError
            raise LLMUnavailableError("Anthropic unreachable") from exc

        if response.stop_reason == "refusal":
            raise LLMUnavailableError("model declined the request (refusal)")
        if response.stop_reason == "max_tokens":
            raise LLMUnavailableError("model output truncated (max_tokens)")
        text = "".join(block.text for block in response.content if getattr(block, "type", None) == "text")
        return LLMResponse(text=text, model=str(getattr(response, "model", self.model)),
                           stop_reason=response.stop_reason)


class OpenAIProvider(LLMProvider):
    mode = LLMMode.LIVE

    def __init__(
        self,
        *,
        model: str | None = None,
        client: Any | None = None,
        max_tokens: int = 16000,
        timeout_seconds: float = 120.0,
    ) -> None:
        self.model = model or os.environ.get("OPENAI_MODEL") or ""
        if not self.model:
            raise ValueError("OPENAI_MODEL is required for the OpenAI provider")
        self._max_tokens = max_tokens
        if client is None:
            import openai

            client = openai.OpenAI(timeout=timeout_seconds, max_retries=2)  # reads OPENAI_API_KEY
        self._client = client

    def generate(self, request: LLMRequest) -> LLMResponse:
        import openai

        messages = [{"role": "system", "content": request.system}, *request.messages]
        try:
            response = self._client.chat.completions.create(
                model=self.model, messages=messages, max_completion_tokens=self._max_tokens)
        except openai.AuthenticationError as exc:
            raise LLMUnavailableError("OpenAI authentication failed") from exc
        except openai.RateLimitError as exc:
            raise LLMUnavailableError("OpenAI rate limit or quota exceeded") from exc
        except openai.BadRequestError as exc:
            raise LLMUnavailableError(f"OpenAI rejected the request: {exc.message}") from exc
        except openai.APIStatusError as exc:
            raise LLMUnavailableError(f"OpenAI API error {exc.status_code}") from exc
        except openai.APIConnectionError as exc:  # includes APITimeoutError
            raise LLMUnavailableError("OpenAI unreachable") from exc

        if not response.choices:
            raise LLMUnavailableError("OpenAI returned no choices")
        choice = response.choices[0]
        if getattr(choice.message, "refusal", None):
            raise LLMUnavailableError("model declined the request (refusal)")
        if choice.finish_reason == "length":
            raise LLMUnavailableError("model output truncated (max_completion_tokens)")
        if choice.finish_reason == "content_filter":
            raise LLMUnavailableError("model output withheld by the content filter")
        return LLMResponse(text=choice.message.content or "", model=str(getattr(response, "model", self.model)),
                           stop_reason=choice.finish_reason)


Script = Callable[[LLMRequest], str] | Sequence[str]


class MockLLMProvider(LLMProvider):
    """Deterministic scripted provider. A sequence is replayed in order (last entry repeats);
    a callable receives each request and returns text."""

    mode = LLMMode.MOCK

    def __init__(self, script: Script) -> None:
        self.model = "mock"
        self._script = script
        self.requests: list[LLMRequest] = []

    def generate(self, request: LLMRequest) -> LLMResponse:
        self.requests.append(request)
        if callable(self._script):
            text = self._script(request)
        else:
            if not self._script:
                raise LLMUnavailableError("empty mock script")
            index = min(len(self.requests) - 1, len(self._script) - 1)
            text = self._script[index]
        return LLMResponse(text=text, model="mock", stop_reason="end_turn")


def build_provider(backend: str | None, mock_script: Script) -> LLMProvider:
    """``backend`` is "anthropic", "openai" or None (no API key -> MOCK, clearly labeled).
    Keys are read by the SDKs from the environment; never hard-coded."""
    if backend == "anthropic":
        return AnthropicProvider()
    if backend == "openai":
        return OpenAIProvider()
    _log.warning("llm_mode_mock", extra={"label": MOCK_LABEL})
    return MockLLMProvider(mock_script)
