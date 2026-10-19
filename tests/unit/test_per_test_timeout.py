"""The per-test timeout in tests/conftest.py turns a hang into a failure with thread stacks, never a silent wait."""

import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


# A child test that fakes a standby: from now on the standby-counting clock reads JUMP seconds later, while the
# watchdog's wait (running time) does not advance. RESULT is the test's own outcome.
FAKED_STANDBY = (
    "import tests.conftest as watchdog\n\n"
    "def test_machine_slept():\n"
    "    real = watchdog._elapsed_clock\n"
    "    watchdog._elapsed_clock = lambda: real() + {jump}\n"
    "    assert {result}\n"
)
# A child test whose wall clock jumps (an NTP or manual clock change); the standby-counting clock is untouched.
WALL_CLOCK_CHANGED = (
    "import time\n\n"
    "def test_clock_was_set_forward():\n"
    "    real = time.time\n"
    "    time.time = lambda: real() + 5000\n"
)


def run_child(tmp_path: Path, body: str, timeout: str) -> subprocess.CompletedProcess[str]:
    test = tmp_path / "test_child.py"
    test.write_text(body, encoding="utf-8")
    env = {**os.environ, "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": "", "TEST_TIMEOUT": timeout,
           "TEST_TIMEOUT_GRACE": "2", "PYTHONPATH": str(REPO)}
    return subprocess.run([sys.executable, "-m", "pytest", "-p", "tests.conftest", "-q", "-o", "addopts=",
                           "--rootdir", str(tmp_path), "-p", "no:cacheprovider", str(test)],
                          cwd=REPO, env=env, capture_output=True, text=True, timeout=120)


def test_a_test_that_hangs_is_stopped_with_thread_stacks(tmp_path):
    proc = run_child(tmp_path, "import time\n\ndef test_hangs():\n    time.sleep(60)\n", timeout="2")
    output = proc.stdout + proc.stderr
    assert proc.returncode != 0
    assert "TEST TIMEOUT: " in output and "test_hangs ran longer than 2s" in output
    assert "Thread 0x" in output or "Current thread" in output  # faulthandler's stack dump
    assert "TEST PAUSED" not in output  # a real hang is never reported as standby


def test_a_fast_test_is_untouched_and_zero_disables(tmp_path):
    for timeout in ("5", "0"):
        proc = run_child(tmp_path, "def test_quick():\n    assert True\n", timeout=timeout)
        assert proc.returncode == 0, proc.stdout + proc.stderr
        assert "TEST TIMEOUT" not in proc.stdout + proc.stderr
        assert "TEST PAUSED" not in proc.stdout + proc.stderr


def test_a_standby_past_the_timeout_is_reported_as_paused_not_a_hang(tmp_path):
    proc = run_child(tmp_path, FAKED_STANDBY.format(jump=500, result=True), timeout="60")
    output = proc.stdout + proc.stderr
    assert proc.returncode == 0, output  # the test passed; only the note is added
    assert "1 passed" in output
    assert "+++ TEST PAUSED: " in output and "test_machine_slept" in output
    assert "the machine was probably in standby or sleep, not hung" in output
    assert "TEST TIMEOUT" not in output


def test_the_paused_note_never_turns_a_failure_into_a_pass(tmp_path):
    proc = run_child(tmp_path, FAKED_STANDBY.format(jump=500, result=False), timeout="60")
    output = proc.stdout + proc.stderr
    assert proc.returncode == 1, output  # pytest's own exit code for a failed test
    assert "1 failed" in output and "+++ TEST PAUSED: " in output


def test_a_standby_within_the_timeout_says_nothing(tmp_path):
    proc = run_child(tmp_path, FAKED_STANDBY.format(jump=30, result=True), timeout="60")
    output = proc.stdout + proc.stderr
    assert proc.returncode == 0, output
    assert "TEST PAUSED" not in output and "TEST TIMEOUT" not in output


def test_a_wall_clock_change_never_produces_the_note(tmp_path):
    proc = run_child(tmp_path, WALL_CLOCK_CHANGED, timeout="60")
    output = proc.stdout + proc.stderr
    assert proc.returncode == 0, output
    assert "TEST PAUSED" not in output and "TEST TIMEOUT" not in output
