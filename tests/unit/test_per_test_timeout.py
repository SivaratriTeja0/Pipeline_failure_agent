"""The per-test timeout in tests/conftest.py turns a hang into a failure with thread stacks, never a silent wait."""

import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


# A test that fakes the wall clock: from now on time.time() reads JUMP seconds later, as after a standby or sleep,
# while the running time (the watchdog's waits) does not advance. The watchdog samples the clock every 0.2 s.
FAKED_STANDBY = (
    "import time\nimport tests.conftest as watchdog\n\n"
    "def test_machine_slept():\n"
    "    real = time.time\n"
    "    watchdog._wall_clock = lambda: real() + {jump}\n"
    "    time.sleep(1.0)\n"
)


def run_child(tmp_path: Path, body: str, timeout: str) -> subprocess.CompletedProcess[str]:
    test = tmp_path / "test_child.py"
    test.write_text(body, encoding="utf-8")
    env = {**os.environ, "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": "", "TEST_TIMEOUT": timeout,
           "TEST_TIMEOUT_GRACE": "2", "TEST_TIMEOUT_TICK": "0.2", "PYTHONPATH": str(REPO)}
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


def test_a_wall_clock_jump_past_the_timeout_is_reported_as_standby_not_a_hang(tmp_path):
    proc = run_child(tmp_path, FAKED_STANDBY.format(jump=500), timeout="60")
    output = proc.stdout + proc.stderr
    assert proc.returncode == 0, output  # the test itself passed; only the note is added
    assert "+++ TEST PAUSED: " in output and "test_machine_slept" in output
    assert "the machine was probably in standby or sleep, not hung" in output
    assert "TEST TIMEOUT" not in output


def test_a_wall_clock_jump_within_the_timeout_says_nothing(tmp_path):
    proc = run_child(tmp_path, FAKED_STANDBY.format(jump=30), timeout="60")
    output = proc.stdout + proc.stderr
    assert proc.returncode == 0, output
    assert "TEST PAUSED" not in output and "TEST TIMEOUT" not in output
