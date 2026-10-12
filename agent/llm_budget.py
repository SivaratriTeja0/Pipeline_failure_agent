"""Cost and call guardrails for real LLM providers (Phase 8, Y1).

Every real provider (Anthropic, OpenAI) is wrapped in ``BudgetedProvider``. Before each call the budget
checks, conservatively, that the call cannot push the run past either cap:

- calls: ``calls_so_far < max_calls``;
- cost:  ``spent + worst_case(call) <= max_cost_usd``, where the worst case is the estimated input
  (``ceil(chars / 3)`` tokens, deliberately pessimistic) at the input price plus the full output allowance
  (``max_output_tokens``) at the output price.

After the call the actual usage reported by the provider replaces the estimate (falling back to the
estimate if the provider reports none). A call that fails after it was sent is still counted, with its
estimated input cost. Once a cap is reached the budget is exhausted: every later call is refused before
any network traffic, so the run aborts at that moment and never overspends. Prices are never guessed:
they come from the operator (LLM_PRICE_INPUT_PER_MTOK / LLM_PRICE_OUTPUT_PER_MTOK, USD per million tokens).
"""

import math
import threading
from typing import TYPE_CHECKING

from pydantic import BaseModel, Field

from agent.llm_provider import LLMProvider, LLMRequest, LLMResponse, LLMUnavailableError
from core.models.enums import LLMMode

if TYPE_CHECKING:
    from core.config import Settings

CHARS_PER_TOKEN_PESSIMISTIC = 3


class LLMBudgetExceeded(LLMUnavailableError):
    """A call was refused because it could exceed the call or cost cap. Nothing was sent."""


class BudgetLimits(BaseModel):
    max_calls: int = Field(gt=0)
    max_cost_usd: float = Field(gt=0)
    price_input_per_mtok: float = Field(gt=0)
    price_output_per_mtok: float = Field(gt=0)
    max_output_tokens: int = Field(gt=0)


class BudgetSummary(BaseModel):
    calls: int
    refused: int
    input_tokens: int
    output_tokens: int
    cost_usd: float
    max_calls: int
    max_cost_usd: float
    exhausted: bool
    exhausted_reason: str | None = None


def estimate_input_tokens(request: LLMRequest) -> int:
    chars = len(request.system) + sum(len(m.get("content", "")) for m in request.messages)
    return math.ceil(chars / CHARS_PER_TOKEN_PESSIMISTIC)


class LLMBudget:
    """Thread-safe call and cost counter shared by every provider call of one run (or one API process)."""

    def __init__(self, limits: BudgetLimits) -> None:
        self.limits = limits
        self._lock = threading.Lock()
        self.calls = 0
        self.refused = 0
        self.input_tokens = 0
        self.output_tokens = 0
        self.cost_usd = 0.0
        self.exhausted_reason: str | None = None

    def _cost(self, input_tokens: int, output_tokens: int) -> float:
        return (input_tokens * self.limits.price_input_per_mtok
                + output_tokens * self.limits.price_output_per_mtok) / 1_000_000

    def worst_case_cost(self, request: LLMRequest) -> float:
        return self._cost(estimate_input_tokens(request), self.limits.max_output_tokens)

    @property
    def exhausted(self) -> bool:
        return self.exhausted_reason is not None

    def reserve(self, request: LLMRequest) -> int:
        """Count the call before it is sent, or refuse it. Returns the estimated input tokens."""
        estimated_in = estimate_input_tokens(request)
        worst = self._cost(estimated_in, self.limits.max_output_tokens)
        with self._lock:
            reason = self.exhausted_reason
            if reason is None and self.calls >= self.limits.max_calls:
                reason = f"call cap reached ({self.calls} of {self.limits.max_calls} calls)"
            elif reason is None and self.cost_usd + worst > self.limits.max_cost_usd:
                reason = (f"cost cap reached: spent ${self.cost_usd:.4f}, the next call could cost up to "
                          f"${worst:.4f}, cap ${self.limits.max_cost_usd:.4f}")
            if reason is not None:
                self.exhausted_reason = reason
                self.refused += 1
                raise LLMBudgetExceeded(f"LLM budget exhausted: {reason}; no further calls are made")
            self.calls += 1
        return estimated_in

    def record(self, *, estimated_in: int, response: LLMResponse | None) -> None:
        if response is None:
            used_in, used_out = estimated_in, 0
        else:
            used_in = response.input_tokens if response.input_tokens is not None else estimated_in
            used_out = (response.output_tokens if response.output_tokens is not None
                        else math.ceil(len(response.text) / CHARS_PER_TOKEN_PESSIMISTIC))
        with self._lock:
            self.input_tokens += used_in
            self.output_tokens += used_out
            self.cost_usd += self._cost(used_in, used_out)
            if self.exhausted_reason is None and self.calls >= self.limits.max_calls:
                self.exhausted_reason = f"call cap reached ({self.calls} of {self.limits.max_calls} calls)"
            elif self.exhausted_reason is None and self.cost_usd >= self.limits.max_cost_usd:
                self.exhausted_reason = f"cost cap reached (${self.cost_usd:.4f} of ${self.limits.max_cost_usd:.4f})"

    def summary(self) -> BudgetSummary:
        with self._lock:
            return BudgetSummary(calls=self.calls, refused=self.refused, input_tokens=self.input_tokens,
                                 output_tokens=self.output_tokens, cost_usd=round(self.cost_usd, 6),
                                 max_calls=self.limits.max_calls, max_cost_usd=self.limits.max_cost_usd,
                                 exhausted=self.exhausted, exhausted_reason=self.exhausted_reason)


class BudgetedProvider(LLMProvider):
    """Wraps a real provider; every call goes through the budget first."""

    mode = LLMMode.LIVE

    def __init__(self, inner: LLMProvider, budget: LLMBudget) -> None:
        self.inner = inner
        self.budget = budget
        self.model = inner.model

    def generate(self, request: LLMRequest) -> LLMResponse:
        estimated_in = self.budget.reserve(request)
        try:
            response = self.inner.generate(request)
        except LLMUnavailableError:
            self.budget.record(estimated_in=estimated_in, response=None)
            raise
        except Exception as exc:  # an SDK surprise is still a counted, failed call (fail closed)
            self.budget.record(estimated_in=estimated_in, response=None)
            raise LLMUnavailableError(f"provider error ({type(exc).__name__})") from exc
        self.budget.record(estimated_in=estimated_in, response=response)
        return response


def limits_from_settings(settings: "Settings") -> BudgetLimits:
    """The API's process-wide budget from LLM_MAX_CALLS / LLM_MAX_COST_USD / LLM_PRICE_*_PER_MTOK
    (validate_startup has already refused a real backend without them)."""
    if None in (settings.llm_max_calls, settings.llm_max_cost_usd, settings.llm_price_input_per_mtok,
                settings.llm_price_output_per_mtok):
        raise ValueError("a real LLM backend needs LLM_MAX_CALLS, LLM_MAX_COST_USD and LLM_PRICE_*_PER_MTOK")
    return BudgetLimits(max_calls=settings.llm_max_calls, max_cost_usd=settings.llm_max_cost_usd,
                        price_input_per_mtok=settings.llm_price_input_per_mtok,
                        price_output_per_mtok=settings.llm_price_output_per_mtok,
                        max_output_tokens=settings.llm_max_output_tokens)
