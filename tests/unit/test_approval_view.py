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


def test_pipelines_never_says_an_admin_may_approve():
    assert av.approvers_line(["priya", "omar"]) == "priya, omar"
    assert av.approvers_line([]) == av.approvers_line(None) == \
        "none: nobody can approve yet (HUMAN ADMIN: Register Pipeline)"
    source = (REPO / "frontend" / "streamlit_app.py").read_text(encoding="utf-8")
    assert "(ADMIN only)" not in source and "approval_view.approvers_line(" in source


def _view(valid, required, records, mode="DRY_RUN"):
    return {"valid_approvals": valid, "approvals_required": required, "approval_records": records,
            "plan": {"plan_version": 1, "execution_mode": mode}}


def _record(who, consumed, version=1, decision="APPROVED"):
    return {"decided_by": who, "decision": decision, "consumed": consumed, "plan_version": version}


def test_an_approval_used_by_the_run_still_shows_as_given():
    """Third walkthrough (2026-11-02): after the dry run used the approval the panel said "0 of 1 required"."""
    assert av.approvals_line(_view(0, 1, [_record("priya", True)])) == "1 of 1 given; used by the dry run"
    assert av.approvals_line(_view(0, 2, [_record("ann", True), _record("ben", True)], "LIVE")) == \
        "2 of 2 given; used by the execution"
    assert av.approvals_line(_view(1, 2, [_record("ann", False)])) == "1 of 2 required"
    assert av.approvals_line(_view(0, 1, [])) == "0 of 1 required"
    assert av.approvals_line(_view(0, 1, [_record("old", True, version=0), _record("x", True, decision="REJECTED")])) \
        == "0 of 1 required"  # another version's or a rejection is not this plan's approval
    source = (REPO / "frontend" / "streamlit_app.py").read_text(encoding="utf-8")
    assert source.count("approval_view.approvals_line(view)") == 2
    assert "f\"{view['valid_approvals']} of {view['approvals_required']} required\"" not in source
