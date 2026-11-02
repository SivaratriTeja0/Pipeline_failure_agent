"""What the UI says about approvals (frontend/approval_view.py). Presentation only: the API counts (SPEC L5)."""

import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
import approval_view as av  # noqa: E402

WHY = "ben's approval is recorded but does not count as a second person: ann and ben were both given APPROVER by x."


def test_an_uncounted_approval_is_explained_after_approve_and_on_the_panel():
    result = {"complete": False, "approvals": 1, "required": 2, "not_counted": [{"principal_id": "ben", "reason": WHY}]}
    assert av.after_approval(result) == f"Approval recorded. {WHY}"
    assert av.not_counted_notes({"approvals_not_counted": [{"principal_id": "ben", "reason": WHY}]}) == [WHY]


def test_a_counted_approval_says_what_happens_next():
    assert av.after_approval({"complete": True, "approvals": 1, "required": 1, "not_counted": []}) == \
        "Approval recorded."
    assert av.after_approval({"complete": False, "approvals": 1, "required": 2, "not_counted": []}) == \
        "Approval recorded. Waiting for another approver (1 of 2)."
    assert av.not_counted_notes({"approvals_not_counted": []}) == [] and av.not_counted_notes({}) == []


def test_the_panel_and_the_dialog_use_these_words():
    source = (REPO / "frontend" / "streamlit_app.py").read_text(encoding="utf-8")
    assert source.count("approval_view.not_counted_notes(") >= 2 and source.count("approval_view.after_approval(") >= 2
