"""Fixes from the new-user walkthrough (2026-10-30), Incident Details: steps in the order a person works, one way to
report a fix, plain condition labels, Approve waiting for every tick, Reject for whoever may stop the plan, the
deciding rerun-safety rules first, and no actions a viewer cannot take. Presentation only; the API decides."""

import sys
from pathlib import Path

from core.remediation.solution_card import TEST_RUN_STEP
from tests.api_helpers import build_api, pid
from core.models.enums import PrincipalType, Role
from tests.integration.test_servers_start import api_server, app_for  # noqa: F401 - api_server is a fixture

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
from status_view import incident_badges  # noqa: E402


def test_card_steps_follow_the_order_a_person_works_in():
    api = build_api(scenario="schema_drift")
    assert api.register().status_code == 201
    incident_id = api.triage("schema_drift").json()["incident_id"]
    steps = [s["text"] for s in api.get(f"/incidents/{incident_id}/solution").json()["card"]["steps"]]
    attest = next(i for i, s in enumerate(steps) if "Click I applied the fix" in s)
    assert steps[-1].startswith(TEST_RUN_STEP) and attest < len(steps) - 1
    assert not TEST_RUN_STEP.startswith("Apply the change")  # the change was made before "I applied the fix"


def test_the_header_does_not_repeat_a_class_that_reads_like_the_state():
    assert incident_badges("MANUAL_FIX_REQUIRED", "MANUAL_FIX_REQUIRED") == ["state"]
    assert incident_badges("NO_ACTION_REQUIRED", "NO_ACTION_REQUIRED") == ["state"]
    assert incident_badges("AWAITING_APPROVAL", "AUTOMATABLE") == ["state", "class"]


def test_the_review_tab_has_one_way_to_report_a_fix():
    source = (REPO / "frontend" / "streamlit_app.py").read_text(encoding="utf-8")
    assert "I applied a fix - re-investigate" not in source  # the Solution card's I applied the fix is the one way


def test_the_pending_list_says_who_may_reject():
    api = build_api()
    incident_id, view = api.hero_plan()
    rid = view["plan"]["remediation_id"]

    def may_reject(who):
        return next(v for v in api.get("/approvals/pending", who=who).json()
                    if v["plan"]["remediation_id"] == rid)["caller_may_reject"]

    assert may_reject(pid(PrincipalType.HUMAN, Role.APPROVER)) is True  # listed
    assert may_reject(pid(PrincipalType.HUMAN, Role.ADMIN)) is True  # an ADMIN may always stop a plan
    assert may_reject(pid(PrincipalType.HUMAN, Role.VIEWER)) is False
    assert may_reject(pid(PrincipalType.SERVICE, Role.ADMIN)) is False


def test_conditions_read_plainly_and_approve_waits_for_every_tick(api_server):
    url, _ = api_server
    at = app_for(url, "Incident Details", principal="demo-engineer")
    acks = [cb for cb in at.checkbox if (cb.key or "").startswith("ack-")]
    assert acks and not any(cb.label.startswith("cond-") for cb in acks), [cb.label for cb in acks]
    assert next(b for b in at.button if b.label == "Approve this exact plan").disabled is True
    for cb in acks:
        cb.check()
    at.run()
    assert next(b for b in at.button if b.label == "Approve this exact plan").disabled is False


def test_rerun_safety_shows_the_deciding_rules_and_folds_the_rest(api_server):
    url, _ = api_server
    at = app_for(url, "Incident Details", principal="demo-viewer")
    assert any(e.label == "All rerun-safety rules" for e in at.expander)
    deciding = next(df.value for df in at.dataframe if "rule" in df.value.columns and "detail" in df.value.columns)
    assert len(deciding) < 13 and deciding.astype(str).apply(lambda c: c.str.contains("nan")).sum().sum() == 0


def test_a_viewer_is_not_offered_feedback_or_close(api_server):
    url, _ = api_server
    at = app_for(url, "Incident Details", principal="demo-viewer")
    labels = [b.label for b in at.button]
    assert "Submit feedback" not in labels and "Close incident manually" not in labels
    assert any("An engineer or admin can review this diagnosis" in c.value for c in at.caption)
