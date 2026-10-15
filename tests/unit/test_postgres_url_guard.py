"""The suite creates and drops schemas, so it refuses any TEST_POSTGRES_URL that is not a local throwaway database:
the host must be localhost / 127.0.0.1 / ::1 and the database name must start with test_ (tests/store_backend.py)."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests.store_backend import postgres_url_problem

REPO = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("url", [
    "postgresql://triage@localhost:55432/test_triage",
    "postgresql://triage@127.0.0.1:55432/test_suite",
    "postgresql+psycopg://triage@[::1]:5432/test_x",
])
def test_a_local_test_database_is_accepted(url):
    assert postgres_url_problem(url) is None


@pytest.mark.parametrize("url, why", [
    ("postgresql://triage@db.example.com:5432/test_triage", "must point at localhost"),
    ("postgresql://triage@10.0.0.5:5432/test_triage", "must point at localhost"),
    ("postgresql://triage@localhost:5432/triage", "must start with test_"),
    ("postgresql://triage@localhost:5432/production_test_copy", "must start with test_"),
    ("postgresql://triage@localhost:5432/", "must start with test_"),
    ("sqlite:///test_x.db", "must be a PostgreSQL URL"),
    ("not a url", "not a valid database URL"),
])
def test_anything_else_is_refused_and_the_reason_never_shows_the_url(url, why):
    problem = postgres_url_problem(url)
    assert problem is not None and why in problem
    assert "triage@" not in problem  # the URL (which may hold a password) is never echoed


def test_a_session_with_a_remote_url_refuses_to_start(tmp_path):
    test = tmp_path / "test_child.py"
    test.write_text("def test_never_runs():\n    raise AssertionError('must not run')\n", encoding="utf-8")
    env = {**os.environ, "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": "", "PYTHONPATH": str(REPO),
           "TEST_POSTGRES_URL": "postgresql://triage@db.example.com:5432/test_triage", "TEST_STORE": "memory"}
    proc = subprocess.run([sys.executable, "-m", "pytest", "-p", "tests.conftest", "-q", "-o", "addopts=",
                           "--rootdir", str(tmp_path), "-p", "no:cacheprovider", str(test)],
                          cwd=REPO, env=env, capture_output=True, text=True, timeout=120)
    assert proc.returncode != 0
    assert "refusing to run" in proc.stdout + proc.stderr and "must not run" not in proc.stdout + proc.stderr
