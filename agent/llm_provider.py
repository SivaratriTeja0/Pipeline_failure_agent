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

Cost guardrails (Phase 8, Y1): ``build_provider`` only ever returns a real provider wrapped in a
``BudgetedProvider`` (agent/llm_budget.py) with call and cost caps, and the SDK clients are created with
``max_retries=0`` so one counted call is at most one billed request. Whether a real provider is used at all
is decided by core.config (ALLOW_LIVE_LLM=true is required).
"""

import os
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field

from core.logging_setup import get_logger
from security.secrets import redact_configured_secrets, scrub_secrets
from core.models.enums import LLMMode

if TYPE_CHECKING:
    from agent.llm_budget import LLMBudget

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
    input_tokens: int | None = None  # as reported by the provider; None if it reported nothing
    output_tokens: int | None = None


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
        max_retries: int = 0,
    ) -> None:
        self.model = model or os.environ.get("ANTHROPIC_MODEL") or DEFAULT_MODEL
        if fallbacks is None:
            fallbacks = os.environ.get("ANTHROPIC_FALLBACKS", "default").strip().lower() != "off"
        self._fallbacks = fallbacks
        self._max_tokens = max_tokens
        if client is None:
            import anthropic

            client = anthropic.Anthropic(timeout=timeout_seconds, max_retries=max_retries)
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
            raise LLMUnavailableError(f"Anthropic rejected the request: {_safe(exc.message)}") from exc
        except anthropic.APIStatusError as exc:
            raise LLMUnavailableError(f"Anthropic API error {exc.status_code}") from exc
        except anthropic.APIConnectionError as exc:  # includes APITimeoutError
            raise LLMUnavailableError("Anthropic unreachable") from exc

        if response.stop_reason == "refusal":
            raise LLMUnavailableError("model declined the request (refusal)")
        if response.stop_reason == "max_tokens":
            raise LLMUnavailableError("model output truncated (max_tokens)")
        text = "".join(block.text for block in response.content if getattr(block, "type", None) == "text")
        usage = getattr(response, "usage", None)
        return LLMResponse(text=text, model=str(getattr(response, "model", self.model)),
                           stop_reason=response.stop_reason, input_tokens=_int_or_none(usage, "input_tokens"),
                           output_tokens=_int_or_none(usage, "output_tokens"))


class OpenAIProvider(LLMProvider):
    mode = LLMMode.LIVE

    def __init__(
        self,
        *,
        model: str | None = None,
        client: Any | None = None,
        max_tokens: int = 16000,
        timeout_seconds: float = 120.0,
        max_retries: int = 0,
    ) -> None:
        self.model = model or os.environ.get("OPENAI_MODEL") or ""
        if not self.model:
            raise ValueError("OPENAI_MODEL is required for the OpenAI provider")
        self._max_tokens = max_tokens
        if client is None:
            import openai

            client = openai.OpenAI(timeout=timeout_seconds, max_retries=max_retries)  # reads OPENAI_API_KEY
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
            raise LLMUnavailableError(f"OpenAI rejected the request: {_safe(exc.message)}") from exc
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
        usage = getattr(response, "usage", None)
        return LLMResponse(text=choice.message.content or "", model=str(getattr(response, "model", self.model)),
                           stop_reason=choice.finish_reason, input_tokens=_int_or_none(usage, "prompt_tokens"),
                           output_tokens=_int_or_none(usage, "completion_tokens"))


def _safe(message: object) -> str:
    """Provider error text can echo request data or a key fragment: redact before it travels anywhere."""
    return redact_configured_secrets(scrub_secrets(str(message)).text)[:500]


def _int_or_none(usage: Any, name: str) -> int | None:
    value = getattr(usage, name, None)
    return value if isinstance(value, int) and not isinstance(value, bool) else None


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


def build_provider(backend: str | None, mock_script: Script, budget: "LLMBudget | None" = None) -> LLMProvider:
    """``backend`` is "anthropic", "openai" or None (MOCK, clearly labeled). A real backend requires a
    budget and is always returned wrapped in it; there is no way to get an uncapped real provider here.
    Keys are read by the SDKs from the environment; never hard-coded."""
    if backend is None:
        _log.warning("llm_mode_mock", extra={"label": MOCK_LABEL})
        return MockLLMProvider(mock_script)
    if backend not in ("anthropic", "openai"):
        raise ValueError(f"unknown LLM backend {backend!r}")
    if budget is None:
        raise ValueError("a real LLM provider requires an LLMBudget (call and cost caps)")
    from agent.llm_budget import BudgetedProvider

    max_out = budget.limits.max_output_tokens
    inner: LLMProvider = (AnthropicProvider(max_tokens=max_out) if backend == "anthropic"
                          else OpenAIProvider(max_tokens=max_out))
    return BudgetedProvider(inner, budget)
