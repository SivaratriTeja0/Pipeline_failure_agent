"""The per-test timeout in tests/conftest.py turns a hang into a failure with thread stacks, never a silent wait."""

import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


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


def test_a_fast_test_is_untouched_and_zero_disables(tmp_path):
    for timeout in ("5", "0"):
        proc = run_child(tmp_path, "def test_quick():\n    assert True\n", timeout=timeout)
        assert proc.returncode == 0, proc.stdout + proc.stderr
        assert "TEST TIMEOUT" not in proc.stdout + proc.stderr
