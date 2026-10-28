"""Per-connection LLM consent (SPEC B3): a gate in front of the real provider.

Consent is read immediately before every request, never only at diagnosis: the orchestrator opens a consent scope
for the incident's pipeline around each triage (first diagnosis, re-triage, later cycles) and its solution prose, and
the gate asks that scope each time the model would be called. With consent off, or with no scope at all (fail
closed), the request is refused before anything is sent, and the existing deterministic fallbacks take over: the
investigation leaves the root cause UNKNOWN and says why, the planner and the solution card use deterministic text.

The scripted MOCK sends nothing anywhere, so it is not gated; its output is labelled MOCK as before.
"""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from agent.llm_provider import LLMMode, LLMProvider, LLMRequest, LLMResponse, LLMUnavailableError

# What the check of the current scope returns: None when consent is given, else the reason shown in the report.
ConsentCheck = Callable[[], str | None]

NO_CONSENT_CONNECTION = "AI not used: no consent for this connection"
NO_CONSENT_WITHOUT_CONNECTION = ("AI not used: no consent for pipelines without a connection "
                                 "(LLM_CONSENT_WITHOUT_CONNECTION)")
NO_SCOPE = "AI not used: no consent scope for this request"

_scope: ContextVar[ConsentCheck | None] = ContextVar("llm_consent_scope", default=None)


@contextmanager
def consent_scope(check: ConsentCheck) -> Iterator[None]:
    token = _scope.set(check)
    try:
        yield
    finally:
        _scope.reset(token)


class ConsentGatedProvider(LLMProvider):
    def __init__(self, inner: LLMProvider) -> None:
        self.inner = inner
        self.mode = inner.mode
        self.model = inner.model

    def generate(self, request: LLMRequest) -> LLMResponse:
        if self.inner.mode is LLMMode.LIVE:
            check = _scope.get()
            refusal = NO_SCOPE if check is None else check()
            if refusal is not None:
                raise LLMUnavailableError(refusal)
        return self.inner.generate(request)
