"""The operator's command line, from the new-user walkthrough (2026-10-30): every command says what it does, the help
uses no internal SPEC wording, and audit log lines do not clutter the screen (the audit chain still records them)."""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from api import cli

REPO = Path(__file__).resolve().parents[2]


def help_text(capsys) -> str:
    with pytest.raises(SystemExit):
        cli.main(["--help"])
    return capsys.readouterr().out


def test_every_command_has_a_help_line_and_no_spec_wording(capsys, monkeypatch):
    monkeypatch.setattr(cli, "load_dotenv", lambda *a, **k: None)
    out = help_text(capsys)
    commands = re.search(r"\{([a-z,-]+)\}", out).group(1).split(",")
    described = {m.group(1) for m in re.finditer(r"^ {4}([a-z-]+)\s+\S", out, re.M)}
    wrapped = {m.group(1) for m in re.finditer(r"^ {4}([a-z-]+)\n {20,}\S", out, re.M)}
    missing = [c for c in commands if c not in described | wrapped]
    assert not missing, missing
    assert "SPEC" not in out


def test_bootstrap_admin_prints_no_audit_log_lines(tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("ANTHROPIC_", "OPENAI_", "LLM_", "DATABASE_"))}
    env.update({"DATABASE_URL": f"sqlite:///{(tmp_path / 'cli.db').as_posix()}", "ANTHROPIC_API_KEY": "",
                "OPENAI_API_KEY": "", "PYTHONPATH": str(REPO)})  # A-05: empty LLM keys, as a dict literal
    done = subprocess.run([sys.executable, "-m", "api.cli", "bootstrap-admin", "--id", "first-admin",
                           "--password-stdin"], cwd=REPO, env=env, capture_output=True, text=True,
                          input="a long enough test-only password\n")
    assert done.returncode == 0, done.stderr
    assert "created first-admin" in done.stdout
    assert "audit_event" not in done.stderr and '"level"' not in done.stderr, done.stderr
