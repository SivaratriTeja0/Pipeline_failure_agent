"""Audit Log, Verify the whole chain (GET /audit/verify), from the third new-user walkthrough (2026-11-02): the result
reads as a sentence instead of raw JSON. Display only; the API verifies."""

import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
from status_view import chain_result_text  # noqa: E402


def test_an_intact_chain_reads_as_a_sentence():
    text = chain_result_text({"valid": True, "checked": 81, "broken_at_seq": None, "reason": None})
    assert text == "The audit chain is intact: all 81 events were checked and none was edited or deleted."
    assert chain_result_text({"valid": True, "checked": 1, "broken_at_seq": None, "reason": None}) == \
        "The audit chain is intact: the 1 event was checked and was not edited or deleted."


def test_a_broken_chain_names_where_and_why():
    text = chain_result_text({"valid": False, "checked": 40, "broken_at_seq": 17, "reason": "hash mismatch"})
    assert text == ("The audit chain is broken at event 17 (hash mismatch): an event from there on was edited, "
                    "deleted or added outside the agent. Keep the database as it is and find out who changed it.")


def test_the_audit_page_shows_the_sentence_not_json():
    source = (REPO / "frontend" / "streamlit_app.py").read_text(encoding="utf-8")
    assert "chain_result_text(result)" in source and "(json.dumps(result))" not in source
