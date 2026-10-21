"""Reports and Diagnosis Quality pages (SPEC Part P, amended 2026-10-21; Part S: the offline evaluation is a release
check, not part of the product UI). DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK throughout.
"""

import html
import subprocess
import sys

import httpx
import pytest

from tests.integration.test_servers_start import HERO, REPO, UI, app_for, demo_env, free_port, wait_for

ADMIN, ENGINEER = {"X-Demo-Principal": "demo-admin"}, {"X-Demo-Principal": "demo-engineer"}
REG = {"pipeline_id": "sales_etl", "platform": "airflow", "environment": "production", "healing_enabled": False,
       "allowed_actions": ["RETRY_FAILED_TASK"], "approver_ids": ["demo-engineer"],
       "task_policies": {t: {"task_type": "upsert", "write_mode": "merge", "idempotent": True,
                             "state_mechanism": "none", "concurrency_behavior": "forbid_overlap"}
                         for t in ("extract", "load", "publish")}}


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    """Two incidents for the same failed run: the first, diagnosed with healing off, is superseded by a re-triage
    after an admin turns healing on (SPEC Part N); the second awaits approval."""
    tmp = tmp_path_factory.mktemp("reports")
    port = free_port()
    log = open(tmp / "api.log", "wb")
    env = {**demo_env(tmp), "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": ""}
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "api.main:app", "--port", str(port)], cwd=REPO,
                            env=env, stdout=log, stderr=subprocess.STDOUT)
    url = f"http://127.0.0.1:{port}"
    try:
        wait_for(f"{url}/health")
        assert httpx.post(f"{url}/pipelines/register", json=REG, headers=ADMIN).status_code == 201
        first = httpx.post(f"{url}/triage", json={"pipeline_id": "sales_etl", "failure": HERO}, headers=ENGINEER,
                           timeout=60).json()["incident_id"]
        assert httpx.post(f"{url}/pipelines/register", json={**REG, "healing_enabled": True},
                          headers=ADMIN).status_code == 201
        second = httpx.post(f"{url}/triage", json={"pipeline_id": "sales_etl", "failure": HERO}, headers=ENGINEER,
                            timeout=60).json()["incident_id"]
        assert second != first
        yield url, first, second
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


def card_headline(url: str, incident_id: str) -> str:
    return httpx.get(f"{url}/incidents/{incident_id}/solution", headers=ENGINEER).json()["card"]["headline"]


# ---------------------------------------------------------------- Reports


def test_reports_api_rows_carry_the_solution_card_headline(server):
    url, first, second = server
    rows = {r["incident_id"]: r for r in httpx.get(f"{url}/reports", headers=ENGINEER).json()}
    assert rows[second]["headline"] == card_headline(url, second)
    assert rows[first]["incident_state"] == "SUPERSEDED"


def test_reports_page_one_row_per_incident_with_a_summary_and_superseded_hidden(server):
    url, first, second = server
    at = app_for(url, "Reports")
    assert any(m.value == "1 incident: 1 awaiting approval" for m in at.markdown)
    table = at.dataframe[-1].value
    assert list(table.columns) == ["incident", "pipeline", "task", "run", "headline", "class", "rerun safety", "state",
                                   "time"]
    assert list(table["incident"]) == [second]  # the superseded incident is hidden by default
    assert list(table["headline"]) == [card_headline(url, second)]

    next(t for t in at.toggle if t.label == "Show superseded incidents").set_value(True)
    at.run()
    assert set(at.dataframe[-1].value["incident"]) == {first, second}


def test_reports_page_opens_the_chosen_incident_in_incident_details(server):
    url, _, second = server
    at = app_for(url, "Reports")
    next(s for s in at.selectbox if s.label == "Open an incident").set_value(second)
    next(b for b in at.button if b.label == "Open in Incident Details").click()
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    assert at.sidebar.radio[0].value == "Incident Details" and at.session_state["incident_id"] == second


def test_reports_page_exports_csv_markdown_and_json(server):
    url, _, _ = server
    at = app_for(url, "Reports")
    labels = [b.proto.label for b in at.get("download_button")]
    assert labels == ["Download CSV", "Download Markdown", "Download JSON"]


# ---------------------------------------------------------------- Diagnosis Quality


def test_the_evaluation_page_is_now_diagnosis_quality():
    source = UI.read_text(encoding="utf-8")
    assert '"Diagnosis Quality"' in source and '"Evaluation"' not in source
    # the offline scorecard is a maintainer's release check (SPEC Part S): the product UI never reads or runs it
    assert "evaluation/results" not in source and '"results" / "latest.json"' not in source
    assert "evaluation.evaluator" not in source


def test_diagnosis_quality_without_feedback_says_so_and_shows_no_offline_scorecard(server):
    url, _, _ = server
    at = app_for(url, "Diagnosis Quality")
    text = html.unescape(" ".join(m.value for m in at.markdown))  # the empty state escapes its text
    assert "No engineer feedback yet" in text and "Review & actions" in text
    assert not [b for b in at.button if "Re-run" in b.label]
    assert not [m for m in at.metric if m.label in ("Scenarios passed", "Approval bypasses")]
    assert "Offline scorecard" not in text and "Safety gates" not in text


def test_diagnosis_quality_measures_engineer_feedback_on_real_incidents(server):
    url, _, second = server
    assert httpx.post(f"{url}/feedback", json={"incident_id": second, "feedback_status": "CONFIRMED"},
                      headers=ENGINEER).status_code == 201
    at = app_for(url, "Diagnosis Quality")
    labels = {m.label: m.value for m in at.metric}
    assert labels["Diagnosis confirmed"] == "100%"
    # no HIGH-confidence diagnosis was reviewed (the hero is MEDIUM), so the rate is undefined, not 0%
    assert labels["Overconfidence (HIGH but wrong)"] == "-"
