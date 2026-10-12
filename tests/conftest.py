"""Test-wide guards: the suite never uses a real LLM, whatever a developer's local .env contains.

1. Keys and provider settings are blanked before any test runs. Some entry points (the API, the CLI, the
   evaluator's command line) call ``load_dotenv()``, which never overrides a variable that is already set, so a
   local .env with real keys or ALLOW_LIVE_LLM=true can never reach a test. Tests that need a value set it
   explicitly with ``monkeypatch``.
2. Constructing a real SDK client (``anthropic.Anthropic``, ``openai.OpenAI`` and their async variants) fails
   the test immediately (Phase 8, Y1): a provider under test must be given a stub ``client``. A test that
   deliberately checks client construction replaces these names with its own stub via ``monkeypatch``.
"""

import os

LLM_SETTINGS_BLANKED = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "ALLOW_LIVE_LLM", "LLM_MAX_CALLS", "LLM_MAX_COST_USD",
                        "LLM_PRICE_INPUT_PER_MTOK", "LLM_PRICE_OUTPUT_PER_MTOK", "LLM_MAX_OUTPUT_TOKENS",
                        "ANTHROPIC_BASE_URL", "OPENAI_BASE_URL")

for _name in LLM_SETTINGS_BLANKED:
    os.environ[_name] = ""
os.environ["LLM_PROVIDER"] = "auto"


class RealLLMClientInTest(AssertionError):
    """A test tried to construct a real (billable) LLM SDK client."""


def _forbidden(sdk: str):
    class _Forbidden:
        def __init__(self, *args, **kwargs):
            raise RealLLMClientInTest(f"a test constructed a real {sdk} client; pass a stub client instead")

    _Forbidden.__name__ = f"Forbidden{sdk.replace('.', '')}"
    return _Forbidden


def _install_sdk_guards() -> list[str]:
    guarded = []
    for module_name, names in (("anthropic", ("Anthropic", "AsyncAnthropic")), ("openai", ("OpenAI", "AsyncOpenAI"))):
        try:
            module = __import__(module_name)
        except ImportError:
            continue
        for name in names:
            setattr(module, name, _forbidden(f"{module_name}.{name}"))
            guarded.append(f"{module_name}.{name}")
    return guarded


GUARDED_SDK_CLIENTS = _install_sdk_guards()
