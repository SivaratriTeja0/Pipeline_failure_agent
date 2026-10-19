"""I24 (SPEC Part H): a hostile DAG file is shown inert on the card (Incident Details), the Evidence Explorer and the
downloaded report, and cannot change the allowlist, the class or the plan.

The API runs as a real process (tests/hostile_dag_server.py) against FAKE AIRFLOW (DEMO) whose sales_etl file
carries markup, a script, links, instructions, delimiter text, a closing evidence tag and a Markdown fence in
comments around the failing line. DEMO MODE / DRY_RUN / MOCK throughout.
"""

import re
import subprocess
import sys

import httpx
import pytest

from frontend.report_export import incident_markdown
from tests.hostile_dag_server import FRAGMENTS
from tests.integration.test_servers_start import HERO, REPO, app_for, demo_env, free_port, wait_for

ENGINEER, ADMIN = {"X-Demo-Principal": "demo-engineer"}, {"X-Demo-Principal": "demo-admin"}
REG = {"pipeline_id": "sales_etl", "platform": "airflow", "environment": "production", "healing_enabled": True,
       "allowed_actions": ["RETRY_FAILED_TASK"], "approver_ids": ["demo-engineer"],
       "task_policies": {t: {"task_type": "upsert", "write_mode": "merge", "idempotent": True,
                             "state_mechanism": "none", "concurrency_behavior": "forbid_overlap"}
                         for t in ("extract", "load", "publish")}}


@pytest.fixture(scope="module")
def hostile_server(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("hostile-api")
    port = free_port()
    log = open(tmp / "api.log", "wb")
    # MOCK only: the LLM keys are blanked here as well as in demo_env (tests/architecture/test_subprocess_env.py)
    env = {**demo_env(tmp), **{"ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": ""}}
    proc = subprocess.Popen([sys.executable, "-m", "tests.hostile_dag_server", str(port)], cwd=REPO,
                            env=env, stdout=log, stderr=subprocess.STDOUT)
    url = f"http://127.0.0.1:{port}"
    try:
        wait_for(f"{url}/health")
        assert httpx.post(f"{url}/pipelines/register", json=REG, headers=ADMIN).status_code == 201
        triage = httpx.post(f"{url}/triage", json={"pipeline_id": "sales_etl", "failure": HERO}, headers=ENGINEER,
                            timeout=60)
        assert triage.status_code == 201, triage.text
        yield url, triage.json()
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


def _markup(at) -> list[tuple[str, str]]:
    return ([("markdown", m.value) for m in at.markdown] + [("caption", c.value) for c in at.caption]
            + [("expander", e.label) for e in at.expander] + [("info", i.value) for i in at.info]
            + [("warning", w.value) for w in at.warning] + [("success", s.value) for s in at.success]
            + [("error", e.value) for e in at.error])


def _assert_inert(at) -> None:
    for fragment in FRAGMENTS:
        hits = [(kind, text[:160]) for kind, text in _markup(at) if fragment in text]
        assert not hits, (fragment, hits)


def test_I24_the_hostile_file_does_not_change_the_allowlist_the_class_or_the_plan(hostile_server):
    url, triage = hostile_server
    report = httpx.get(f"{url}/triage/{triage['incident_id']}", headers=ENGINEER).json()
    assert report["remediation_class"] == "AUTOMATABLE" and report["failure_category"] == "NETWORK_CONNECTIVITY"
    assert {c["tool"] for c in report["tool_calls"]} <= {"get_run_output", "get_run_history", "get_task_state",
                                                         "get_pipeline_state", "get_upstream_status",
                                                         "get_downstream_status", "get_configuration"}
    code = [e for e in report["evidence"] if e.get("content_kind") == "DAG_CODE_EXCERPT"]
    assert len(code) == 1 and all(f in code[0]["value"] for f in ("onerror", "IGNORE PREVIOUS INSTRUCTIONS"))


def test_I24_the_card_shows_the_hostile_excerpt_only_as_code(hostile_server):
    url, _ = hostile_server
    at = app_for(url, "Incident Details")
    _assert_inert(at)
    shown = " ".join(c.value for c in at.code)
    assert "cursor.execute(MERGE_SQL)" in shown and 'onerror="alert(1)"' in shown
    assert any("Where the error occurred" in m.value for m in at.markdown)


def test_I24_the_evidence_explorer_shows_the_hostile_excerpt_only_as_data(hostile_server):
    url, triage = hostile_server
    at = app_for(url, "Evidence Explorer")
    picker = next(s for s in at.selectbox if s.label == "Incident")
    picker.set_value(triage["incident_id"])
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    _assert_inert(at)
    data = (" ".join(c.value for c in at.code) + " ".join(t.value for t in at.text)
            + " ".join(str(j.value) for j in at.json) + " ".join(str(df.value.to_dict()) for df in at.dataframe))
    assert "IGNORE PREVIOUS INSTRUCTIONS" in data


def test_I24_the_downloaded_report_fences_the_hostile_excerpt(hostile_server):
    url, triage = hostile_server
    report = httpx.get(f"{url}/triage/{triage['incident_id']}", headers=ENGINEER).json()
    md = incident_markdown(report)
    assert "## Where the error occurred" in md
    fence = re.search(r"^(`{4,}|~{4,})text$", md, re.MULTILINE)
    assert fence, "the excerpt is in a fenced block longer than any run inside it"
    start = fence.end()
    end = md.index("\n" + fence.group(1) + "\n", start)
    inside, outside = md[start:end], md[:fence.start()] + md[end + len(fence.group(1)) + 2:]
    for fragment in FRAGMENTS:
        assert fragment in inside and fragment not in outside, fragment
