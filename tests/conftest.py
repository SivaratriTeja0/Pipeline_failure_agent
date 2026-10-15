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


# ---------------------------------------------------------------- TEST_STORE (tests/store_backend.py)

import pytest  # noqa: E402

from tests import store_backend  # noqa: E402

if store_backend.STORE == "postgres" and not store_backend.PG_URL:
    raise pytest.UsageError("TEST_STORE=postgres needs TEST_POSTGRES_URL (a throwaway database)")
if store_backend.PG_URL and (_pg_problem := store_backend.postgres_url_problem(store_backend.PG_URL)):
    raise pytest.UsageError(f"refusing to run: {_pg_problem}")  # never a shared or remote database

if store_backend.STORE != "memory":
    from database import repository as _repository

    _real_database_init = _repository.Database.__init__

    def _tracked_database_init(self, url: str) -> None:
        _real_database_init(self, url)
        store_backend.track(self)

    _repository.Database.__init__ = _tracked_database_init


def pytest_report_header(config) -> str:
    return f"TEST_STORE={store_backend.STORE}"


@pytest.fixture(autouse=True)
def _store_backend_cleanup():
    yield
    store_backend.after_test()


def pytest_sessionfinish(session, exitstatus) -> None:
    store_backend.after_session()


# ---------------------------------------------------------------- per-test timeout (no extra dependency)
# A test running longer than TEST_TIMEOUT_SECONDS (ini ``test_timeout``, env TEST_TIMEOUT; 0 disables) gets every
# thread's stack dumped to stderr and a KeyboardInterrupt in the main thread, so the run stops with a traceback
# instead of hanging. A test stuck in C code that cannot be interrupted ends the process 30 seconds later. A
# watchdog thread is used rather than faulthandler's single timer, which pytest's faulthandler_timeout also uses.

import _thread  # noqa: E402
import faulthandler  # noqa: E402
import sys  # noqa: E402
import threading  # noqa: E402

_HARD_EXIT_GRACE = float(os.environ.get("TEST_TIMEOUT_GRACE") or 30.0)


def pytest_addoption(parser) -> None:
    parser.addini("test_timeout", "per-test timeout in seconds (0 disables); env TEST_TIMEOUT overrides", default="0")


def _test_timeout(config) -> float:
    raw = os.environ.get("TEST_TIMEOUT") or config.getini("test_timeout") or "0"
    return max(0.0, float(raw))


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_protocol(item, nextitem):
    limit = _test_timeout(item.config)
    if not limit:
        yield
        return
    finished = threading.Event()

    def watchdog() -> None:
        if finished.wait(limit):
            return
        capture = item.config.pluginmanager.getplugin("capturemanager")
        if capture is not None:  # write to the real terminal: captured output would be lost on a hard exit
            capture.suspend_global_capture(in_=True)
        sys.stderr.write(f"\n+++ TEST TIMEOUT: {item.nodeid} ran longer than {limit:.0f}s; thread stacks follow\n")
        sys.stderr.flush()
        faulthandler.dump_traceback(file=sys.stderr, all_threads=True)
        sys.stderr.flush()
        _thread.interrupt_main()
        if not finished.wait(_HARD_EXIT_GRACE):
            sys.stderr.write(f"+++ TEST TIMEOUT: {item.nodeid} did not stop; ending the test process\n")
            sys.stderr.flush()
            os._exit(3)

    guard = threading.Thread(target=watchdog, name=f"test-timeout:{item.nodeid}", daemon=True)
    guard.start()
    try:
        yield
    finally:
        finished.set()
