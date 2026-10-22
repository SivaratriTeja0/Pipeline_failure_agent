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


# ---------------------------------------------------------------- never the developer's own database

class DeveloperDatabaseInTest(AssertionError):
    """A test tried to open the repository's own triage.db (the default DATABASE_URL)."""


def _install_developer_database_guard() -> str:
    """3. No test may open the repository's triage.db, the default DATABASE_URL: a test that forgets to set
    DATABASE_URL fails before the file is touched (it is the developer's own data)."""
    from pathlib import Path

    from sqlalchemy.engine import make_url

    from database import repository

    forbidden = (Path(__file__).resolve().parents[1] / "triage.db").resolve()
    original = repository.Database.__init__

    def guarded(self, url, *args, **kwargs):
        parsed = make_url(repository.engine_url(url))
        if parsed.get_backend_name() == "sqlite" and parsed.database and parsed.database != ":memory:":
            if Path(parsed.database).resolve() == forbidden:
                raise DeveloperDatabaseInTest("a test opened the repository's triage.db; give it its own DATABASE_URL")
        original(self, url, *args, **kwargs)

    repository.Database.__init__ = guarded
    return str(forbidden)


GUARDED_DEVELOPER_DATABASE = _install_developer_database_guard()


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
#
# The timeout counts running time: Windows does not count time in standby or sleep toward a wait, so a machine that
# sleeps mid-test pauses the test instead of timing it out (seen 2026-10-16 and 2026-10-19, Kernel-Power 506/507).
# After each test the elapsed time is read from a clock that keeps counting through standby and cannot be set:
# QueryPerformanceCounter (time.perf_counter) on Windows, CLOCK_BOOTTIME on Linux. A test whose elapsed time passed
# the timeout while the watchdog, which waited for the timeout in running time, never fired gets a "TEST PAUSED"
# note. The wall clock is not used, so an NTP or manual clock change cannot produce the note. The note changes no
# outcome: a failing test still fails and the exit code is pytest's own.

import _thread  # noqa: E402
import faulthandler  # noqa: E402
import sys  # noqa: E402
import threading  # noqa: E402
import time  # noqa: E402

_HARD_EXIT_GRACE = float(os.environ.get("TEST_TIMEOUT_GRACE") or 30.0)
_PAUSE_SLACK = 5.0  # elapsed must pass the timeout by this much, so a watchdog about to fire is never reported


def _standby_counting_clock() -> float:
    if hasattr(time, "CLOCK_BOOTTIME"):  # Linux: CLOCK_MONOTONIC stops during suspend, CLOCK_BOOTTIME does not
        return time.clock_gettime(time.CLOCK_BOOTTIME)
    return time.perf_counter()  # Windows: QueryPerformanceCounter keeps counting through standby


_elapsed_clock = _standby_counting_clock  # module attribute so a test can fake a standby (test_per_test_timeout.py)


def _write_to_terminal(config, text: str) -> None:
    capture = config.pluginmanager.getplugin("capturemanager")
    if capture is not None:  # write to the real terminal: captured output would be lost
        capture.suspend_global_capture(in_=True)
    try:
        sys.stderr.write(text)
        sys.stderr.flush()
    finally:
        if capture is not None:
            capture.resume_global_capture()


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
    clock = {"start": _elapsed_clock(), "fired": False}

    def watchdog() -> None:
        if finished.wait(limit):
            return
        clock["fired"] = True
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
        guard.join(timeout=1.0)
        elapsed = _elapsed_clock() - clock["start"]
        if elapsed > limit + _PAUSE_SLACK and not clock["fired"]:
            _write_to_terminal(item.config, (
                f"\n+++ TEST PAUSED: {item.nodeid} took {elapsed:.0f}s, past the {limit:.0f}s timeout, but the "
                f"timeout (which counts running time only) did not fire; the machine was probably in standby or "
                f"sleep, not hung. Keep the machine awake for long runs. The test's own result is unchanged.\n"))
