"""Feedback-measured accuracy, similar incidents (reference only), Prometheus metrics, self-service
password change and the labelled-corpus export."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from api.cli import labelled_case
from api.metrics import render_metrics
from core.models.audit import AuditEvent
from core.models.enums import AuditEventType
from core.models.report import UniversalTriageReport
from evaluation.feedback import feedback_accuracy, similar_incidents
from security.auth import LoginError, PasswordPolicyError
from tests.api_helpers import build_api
from tests.security.test_password_login import PASSWORD, make_login, signed_in

NEW_PASSWORD = "an entirely different passphrase"


def report(incident_id, *, mode="LIVE", label=None, category="NETWORK_CONNECTIVITY", confidence="HIGH",
           pipeline="sales_etl", task="load", sub=None, created="2026-10-01T00:00:00+00:00"):
    return {"incident_id": incident_id, "llm_mode": mode, "feedback_status": label, "failure_category": category,
            "failure_subcategory": sub, "confidence": confidence, "pipeline_id": pipeline, "task_id": task,
            "remediation_class": "AUTOMATABLE", "incident_state": "RESOLVED", "created_at": created,
            "actual_root_cause": None}


# ---------------------------------------------------------------- feedback accuracy


def test_feedback_accuracy_splits_modes_and_measures_overconfidence():
    reports = [report("a", label="CONFIRMED"), report("b", label="INCORRECT"), report("c", label="PARTIALLY_CORRECT",
               confidence="MEDIUM"), report("d"), report("m1", mode="MOCK", label="CONFIRMED")]
    result = feedback_accuracy(reports)
    live = next(m for m in result.modes if m.llm_mode == "LIVE")
    mock = next(m for m in result.modes if m.llm_mode == "MOCK")
    assert (live.incidents, live.labelled, live.coverage) == (4, 3, 0.75)
    assert live.accuracy == pytest.approx(1 / 3, abs=1e-3) and live.accuracy_incl_partial == pytest.approx(2 / 3, abs=1e-3)
    assert live.high_confidence_labelled == 2 and live.overconfidence_rate == 0.5
    assert live.by_category["NETWORK_CONNECTIVITY"].labelled == 3
    assert mock.accuracy == 1.0 and result.labelled == 4  # MOCK never mixed into LIVE
    assert "MOCK" in result.caveat


def test_feedback_accuracy_without_labels_reports_none_not_zero():
    live = feedback_accuracy([report("a")]).modes[0]
    assert live.labelled == 0 and live.accuracy is None and live.overconfidence_rate is None


# ---------------------------------------------------------------- similar incidents


def test_similar_incidents_rank_same_task_and_category_first_and_skip_unrelated():
    target = report("t", sub="connection_reset")
    others = [
        report("same-task", category="NETWORK_CONNECTIVITY", sub="connection_reset", label="CONFIRMED"),
        report("same-category-elsewhere", pipeline="orders_etl", task="x"),
        report("same-task-other-cause", category="CONFIGURATION"),
        report("unrelated", pipeline="orders_etl", task="x", category="DATA_QUALITY"),
        target,
    ]
    ids = [s.incident_id for s in similar_incidents(target, others)]
    assert ids == ["same-task", "same-task-other-cause", "same-category-elsewhere"]
    best = similar_incidents(target, others)[0]
    assert best.match == ["same_task", "same_category", "same_subcategory"]


# ---------------------------------------------------------------- metrics renderer


def test_metrics_render_counts_and_durations_without_free_text():
    t0 = datetime(2026, 10, 9, 9, 0, tzinfo=timezone.utc)

    def ev(seq, kind, minutes, rid=None):
        return AuditEvent(seq=seq, timestamp=t0 + timedelta(minutes=minutes), incident_id="inc-1", remediation_id=rid,
                          actor="SYSTEM", event_type=kind, payload={"reason": "secret log text"},
                          payload_hash="x", prev_hash="y", hash="z")

    events = [ev(1, AuditEventType.INCIDENT_CREATED, 0), ev(2, AuditEventType.APPROVAL_REQUESTED, 1, "rem-1"),
              ev(3, AuditEventType.APPROVAL_GRANTED, 4, "rem-1"), ev(4, AuditEventType.INCIDENT_RESOLVED, 10)]
    text = render_metrics(incident_states=["RESOLVED", "BLOCKED", "RESOLVED"], remediation_classes=["AUTOMATABLE"],
                          plan_statuses=[("SUCCESS", True), ("BLOCKED", False)], pending_approvals=2, halted=False,
                          events=events, audit_chain_valid=True, accuracy=feedback_accuracy([report("a", label="CONFIRMED")]))
    assert 'triage_incidents{state="RESOLVED"} 2' in text
    assert "triage_plans_executed 1" in text and "triage_approvals_pending 2" in text
    assert "triage_time_to_resolution_seconds_mean 600" in text
    assert "triage_approval_latency_seconds_mean 180" in text
    assert 'triage_feedback_accuracy{llm_mode="LIVE"} 1' in text
    assert "secret log text" not in text and "# TYPE triage_incidents gauge" in text


# ---------------------------------------------------------------- API


def test_new_read_endpoints_on_a_real_incident():
    api = build_api()
    incident_id, _ = api.hero_plan()
    assert api.post("/feedback", json={"incident_id": incident_id, "feedback_status": "CONFIRMED"}).status_code == 201
    accuracy = api.get("/evaluation/feedback").json()
    assert accuracy["labelled"] == 1 and accuracy["modes"][0]["llm_mode"] == "MOCK"
    similar = api.get(f"/incidents/{incident_id}/similar").json()
    assert similar["similar"] == [] and "not evidence" in similar["note"]
    assert api.get("/incidents/unknown/similar").status_code == 404
    metrics = api.get("/metrics")
    assert metrics.status_code == 200 and metrics.headers["content-type"].startswith("text/plain")
    assert "triage_audit_chain_valid 1" in metrics.text and 'triage_approvals_pending 1' in metrics.text


def test_change_password_unit_rules():
    login, *_ = make_login(max_failures=2)
    login.set_password("alice", PASSWORD)
    with pytest.raises(PasswordPolicyError, match="differ"):
        login.change_password("alice", PASSWORD, PASSWORD)
    with pytest.raises(PasswordPolicyError, match="at least"):
        login.change_password("alice", PASSWORD, "short")
    with pytest.raises(LoginError):
        login.change_password("alice", "wrong wrong wrong", NEW_PASSWORD)
    with pytest.raises(LoginError) as locked:  # wrong current passwords count towards the lockout
        login.change_password("alice", "wrong wrong wrong", NEW_PASSWORD)
    assert locked.value.locked


def test_change_password_endpoint_ends_sessions_and_is_audited():
    api = build_api()
    session = signed_in(api)
    auth = {"Authorization": f"Bearer {session['token']}"}
    wrong = api.client.post("/auth/password", headers=auth,
                            json={"current_password": "not my password", "new_password": NEW_PASSWORD})
    assert wrong.status_code == 401
    sneaky = api.client.post("/auth/password", headers=auth, json={
        "current_password": PASSWORD, "new_password": NEW_PASSWORD, "principal_id": "carol"})
    assert sneaky.status_code == 422  # no other principal can be named
    weak = api.client.post("/auth/password", headers=auth, json={"current_password": PASSWORD, "new_password": "x"})
    assert weak.status_code == 422
    ok = api.client.post("/auth/password", headers=auth,
                         json={"current_password": PASSWORD, "new_password": NEW_PASSWORD})
    assert ok.json() == {"changed": True, "signed_out": True}
    assert api.client.get("/me", headers=auth).status_code == 401  # the old session ended
    relogin = api.client.post("/auth/login", json={"principal_id": "alice", "password": NEW_PASSWORD})
    assert relogin.status_code == 200
    kinds = [e.event_type for e in api.container.audit_store.for_incident("auth:alice")]
    assert AuditEventType.PASSWORD_CHANGED in kinds and AuditEventType.AUTH_FAILURE in kinds


def test_change_password_refuses_service_principals_and_demo_auth():
    api = build_api()
    body = {"current_password": PASSWORD, "new_password": NEW_PASSWORD}
    assert api.post("/auth/password", who="service-engineer", json=body).status_code == 403
    demo = build_api(demo_auth=True)
    assert demo.client.post("/auth/password", headers={"X-Demo-Principal": "demo-admin"},
                            json=body).status_code == 404


def test_labelled_case_export_shape(tmp_path):
    api = build_api()
    incident_id, _ = api.hero_plan()
    api.post("/feedback", json={"incident_id": incident_id, "feedback_status": "INCORRECT",
                                "actual_root_cause": "expired DB password"})
    stored: UniversalTriageReport = api.container.repo.latest_report(incident_id)
    case = labelled_case(stored)
    assert case["label"] == {"feedback_status": "INCORRECT", "actual_root_cause": "expired DB password",
                             "human_note": None}
    assert case["predicted"]["failure_category"] == "NETWORK_CONNECTIVITY" and case["llm_mode"] == "MOCK"
    assert case["evidence"] and set(case["evidence"][0]) == {"category", "normalized_signal", "description",
                                                             "reliability"}
    json.dumps(case)  # serialisable as one JSONL line


# ---------------------------------------------------------------- printable incident report


def test_incident_markdown_marks_plan_not_executed_and_omits_raw_evidence_values():
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "frontend"))
    from report_export import incident_markdown

    api = build_api()
    incident_id, _ = api.hero_plan()
    report = api.get(f"/triage/{incident_id}").json()
    audit = api.get(f"/incidents/{incident_id}/audit").json()["events"]
    md = incident_markdown(report, audit, "2026-10-09 10:00")
    assert md.startswith("# Incident report: sales_etl")
    assert "**NOT EXECUTED**" in md and "scripted mock output" in md and "State-only verification" in md
    assert "| Remediation class | AUTOMATABLE |" in md and "INCIDENT_CREATED" in md
    # SPEC Part H: the scrubbed DAG-file excerpt is the one value the report shows, and only inside its fence.
    raw_values = [str(e["value"]) for e in report["evidence"]
                  if len(str(e["value"])) > 40 and e.get("content_kind") != "DAG_CODE_EXCERPT"]
    assert raw_values and not any(v in md for v in raw_values)
    (code,) = [e["value"] for e in report["evidence"] if e.get("content_kind") == "DAG_CODE_EXCERPT"]
    section = md[md.index("## Where the error occurred"):md.index("## Rerun safety")]
    assert code.rstrip("\n") in section and "````text" in section
