"""Glossary in the UI: every page's sidebar explains the agent's words, and an incident's headline facts carry their
plain meaning (DEMO MODE / FAKE AIRFLOW (DEMO) / DRY_RUN / MOCK)."""

import sys
from pathlib import Path

import pytest

from tests.integration.test_servers_start import app_for
from tests.integration.test_set_up_healing_ui import diagnosed_with_healing_off, start_server

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "frontend"))
from glossary import GLOSSARY  # noqa: E402


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    url, proc, log = start_server(tmp_path_factory.mktemp("glossary"))
    try:
        diagnosed_with_healing_off(url)
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


def test_the_sidebar_explains_the_words(server):
    at = app_for(server, "Overview")
    assert any(e.label == "What do these words mean?" for e in at.sidebar.expander)
    text = " ".join(m.value for m in at.sidebar.markdown)
    for term in ("AUTOMATABLE", "SAFE_WITH_CONDITIONS", "DRY_RUN", "Plan hash", "Check task"):
        assert term in text and GLOSSARY[term] in text


def test_an_incidents_confidence_and_safety_carry_their_meaning(server):
    at = app_for(server, "Incident Details")
    assert not at.exception, [e.value for e in at.exception]
    metrics = {m.label: m for m in at.metric}
    safety = metrics["Rerun safety"]
    assert GLOSSARY["Rerun safety"] in safety.help and GLOSSARY[safety.value] in safety.help
    assert GLOSSARY["Root-cause confidence"] in metrics["Root-cause confidence"].help
    assert GLOSSARY["Remediation confidence"] in metrics["Remediation confidence"].help
    remediation_class = next(h.value.split(": ", 1)[1] for h in at.subheader
                             if h.value.startswith("Remediation class:"))
    assert any(c.value == GLOSSARY[remediation_class] for c in at.caption)
