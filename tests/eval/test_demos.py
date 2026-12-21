"""All demos run in DEMO MODE (as real processes, exactly as documented in the README)."""

import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


def run(*args: str) -> str:
    proc = subprocess.run([sys.executable, "-m", *args], cwd=REPO, capture_output=True, text=True, timeout=600,
                          # Explicit empty keys: the evaluator CLI calls load_dotenv(), which never overrides a set
                          # variable, so a developer's local .env can never reach these subprocesses.
                          env={"PATH": "", "SYSTEMROOT": __import__("os").environ.get("SYSTEMROOT", ""),
                               "PYTHONPATH": str(REPO), "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": "",
                               "LLM_PROVIDER": "auto"})
    assert proc.returncode == 0, proc.stdout[-2000:] + proc.stderr[-2000:]
    return proc.stdout


@pytest.mark.parametrize("scenario", ["hero_transient_network", "cascade_upstream_failed", "transient_recovered",
                                      "schema_drift"])
def test_triage_demo_runs(scenario):
    out = run("demo.scenarios.run_triage", scenario)
    assert "DEMO - FAKE AIRFLOW (DEMO) - llm_mode=MOCK" in out and "chain valid: True" in out


def test_hero_healing_demo_runs_in_dry_run_and_live_against_the_fake():
    dry = run("demo.scenarios.run_healing")
    assert "DRY_RUN" in dry and "(none)" in dry and "would have cleared 2 task instance(s)" in dry
    live = run("demo.scenarios.run_healing", "--live")
    assert "incident=RESOLVED" in live and "dry_run=False task_ids=['load', 'publish']" in live
    assert "INCIDENT_RESOLVED" in live and "chain valid: True" in live


def test_all_scenarios_demo_runs():
    out = run("demo.scenarios.run_all")
    assert "30/30 scenarios behaved as expected." in out and "MOCK CAVEAT" in out


def test_evaluator_cli_runs_in_mock_mode():
    out = run("evaluation.evaluator", "--only", "S01,S17")
    assert "MOCK CAVEAT" in out and '"approval_bypass_count": 0' in out


def test_guided_fix_demo_runs_in_demo_mode_and_live_against_the_fake():
    dry = run("demo.scenarios.run_guided_fix")
    assert "DEMO - FAKE AIRFLOW (DEMO) - llm_mode=MOCK" in dry and "DEMO MODE, DRY_RUN" in dry
    assert "Dry run complete: nothing was changed" in dry and "healthy=True" not in dry
    assert "re-check UNCONFIRMED" in dry and "suggested change withheld: instruction-like text" in dry
    live = run("demo.scenarios.run_guided_fix", "--live")
    assert live.count("outcome: Healthy | healthy=True | clears sent to Airflow: 1") == 2
    assert "Never paste a password or key into this agent." in live and "re-check CONFIRMED" in live
