"""Evidence Explorer redesign (display only; found in the 2026-10-15 rehearsal: a raw inventory that did not say which
question each item answers, what was excluded, or what happened after the fix).

GET /incidents/{id}/evidence-view returns a view built by core/evidence/explorer.py:
- deterministic groups by evidence category, normalized signal, metadata keys and plan fields (never text search); an
  item may sit under several questions; "All evidence" lists every item; every item appears under some question;
- "cited as support" only from the evidence ids of actual claims (report, plan, Solution card);
- [triage] marker evidence labelled "reported by the task itself, not verified";
- cause-cleared items with their DIRECT/INFERRED basis and the MEDIUM cap for INFERRED;
- "what we couldn't check" from capability status, missing evidence and STALE/MISMATCHED items, with reasons;
- items failing their integrity check (edited, or no digest recorded) flagged;
- plain "Read from" up front, provenance kept for an expander; collected-at; incident state and supersede links;
  "After the fix" from verification.
Raw values are returned as data and rendered inertly by the UI (tested in test_servers_start.py)."""

from core.evidence.conventions import TRIAGE_MARKERS
from core.evidence.explorer import GROUPS
from tests.integration.test_guided_fix import accept, card_of, diagnose, guided_api


def view_of(api, incident_id: str) -> dict:
    r = api.get(f"/incidents/{incident_id}/evidence-view")
    assert r.status_code == 200, r.text
    return r.json()


def hero():
    api, _ = guided_api()
    incident_id = diagnose(api)
    return api, incident_id


def items_by_id(view):
    return {i["evidence_id"]: i for i in view["items"]}


def group(view, key):
    return next(g for g in view["groups"] if g["key"] == key)


# ------------------------------------------------------------------ grouping


def test_every_item_is_in_all_evidence_and_under_at_least_one_question():
    api, incident_id = hero()
    view = view_of(api, incident_id)
    report = api.get(f"/triage/{incident_id}").json()
    stored = {e.evidence_id for e in api.container.store.get_incident(incident_id).evidence}
    assert {i["evidence_id"] for i in view["items"]} == stored and stored
    grouped = set().union(*(set(g["evidence_ids"]) for g in view["groups"]))
    assert grouped == stored  # nothing only in "All evidence"
    assert [g["key"] for g in view["groups"]] == [k for k, _ in GROUPS]  # fixed order
    assert report["incident_id"] == view["incident_id"]


def test_grouping_follows_category_signal_metadata_and_plan_fields():
    api, incident_id = hero()
    view = view_of(api, incident_id)
    items = items_by_id(view)
    plan = card_of(api, incident_id)["plan"]["plan"]
    for eid, item in items.items():
        if item["content_kind"] == "DAG_CODE_EXCERPT":  # SPEC Part H: DAG code is grouped apart from logs
            assert [g["key"] for g in view["groups"] if eid in g["evidence_ids"]] == ["dag_code"], eid
            continue
        if item["category"] in ("LOG", "ERROR", "STACK_TRACE") or item["normalized_signal"]:
            assert eid in group(view, "what_failed")["evidence_ids"], eid
        if item["category"] in ("UPSTREAM", "DOWNSTREAM", "LINEAGE"):
            assert eid in group(view, "upstream_downstream")["evidence_ids"], eid
        if item["category"] == "RUN_HISTORY":
            assert eid in group(view, "history_timing")["evidence_ids"], eid
        if item["is_marker"]:
            assert eid in group(view, "did_it_write")["evidence_ids"] and eid in group(view, "rerun_safe")["evidence_ids"]
    assert set(plan["cause_cleared_evidence_ids"]) <= set(group(view, "cause_cleared")["evidence_ids"])
    assert any(len([g for g in view["groups"] if eid in g["evidence_ids"]]) > 1 for eid in items)  # several questions


def test_grouping_never_reads_the_text_and_is_deterministic():
    from core.evidence.explorer import group_ids
    from core.models.evidence import EvidenceItem

    api, incident_id = hero()
    record = api.container.store.get_incident(incident_id)
    report = api.container.repo.latest_report(incident_id)
    plans = api.container.store.plans_for_incident(incident_id)
    first = group_ids(record.evidence, plans)
    # rewrite every description and value to text that names other questions: the groups do not move
    reworded = [EvidenceItem.model_validate({**e.model_dump(), "description": "upstream downstream history marker "
                                             "wrote cleared safe", "value": "Connection reset; upstream failed"})
                for e in record.evidence]
    assert group_ids(reworded, plans) == first == group_ids(record.evidence, plans)
    assert report is not None


# ------------------------------------------------------------------ labels


def test_cited_as_support_comes_only_from_the_evidence_ids_of_actual_claims():
    from core.models.remediation import RemediationPlan

    api, incident_id = hero()
    view = view_of(api, incident_id)
    report = api.get(f"/triage/{incident_id}").json()
    card = card_of(api, incident_id)["card"]
    plan = RemediationPlan.model_validate(card_of(api, incident_id)["plan"]["plan"])
    claims = [report["root_cause"], report["primary_failure"], report["suggested_fix"]["claim"],
              *report["contributing_causes"], *report["downstream_symptoms"], plan.reason.model_dump(),
              card["plain_cause"], *card["steps"]]
    cited = set().union(*(set(c["evidence_ids"]) for c in claims))
    for eid, item in items_by_id(view).items():
        assert bool(item["cited_as_support"]) == (eid in cited), eid
        assert all(label.startswith("cited as support: ") for label in item["cited_as_support"])


def test_marker_evidence_is_labelled_reported_by_the_task_itself_not_verified():
    api, incident_id = hero()
    view = view_of(api, incident_id)
    stored = {e.evidence_id: e for e in api.container.store.get_incident(incident_id).evidence}
    markers = [eid for eid, e in stored.items() if isinstance(e.metadata.get(TRIAGE_MARKERS), dict)]
    assert markers
    for eid in markers:
        item = items_by_id(view)[eid]
        assert item["is_marker"] and "reported by the task itself, not verified" in item["labels"]
    assert not any("reported by the task itself" in " ".join(i["labels"]) for i in view["items"]
                   if i["evidence_id"] not in markers)


def test_cause_cleared_items_show_their_basis_and_the_medium_cap():
    api, incident_id = hero()
    view = view_of(api, incident_id)
    for eid in group(view, "cause_cleared")["evidence_ids"]:
        item = items_by_id(view)[eid]
        assert item["basis"] in ("DIRECT", "INFERRED")
        if item["basis"] == "INFERRED":
            assert any("capped at MEDIUM" in label for label in item["labels"])
    assert any(items_by_id(view)[e]["basis"] == "INFERRED" for e in group(view, "cause_cleared")["evidence_ids"])


def test_read_from_is_plain_and_provenance_is_kept_separately():
    api, incident_id = hero()
    view = view_of(api, incident_id)
    for item in view["items"]:
        assert item["read_from"] and "get_" not in item["read_from"]  # no tool names up front
        assert set(item["provenance"]) >= {"adapter", "capability", "tool", "source", "collected_at"}
        assert item["collected_at"] == item["provenance"]["collected_at"]
    log = next(i for i in view["items"] if i["category"] == "LOG")
    assert log["read_from"].startswith("Airflow task log") and "try 1" in log["read_from"]


# ------------------------------------------------------------------ what we couldn't check


def test_couldnt_check_lists_unavailable_capabilities_with_reasons():
    api, incident_id = hero()
    view = view_of(api, incident_id)
    report = api.get(f"/triage/{incident_id}").json()
    unavailable = {k for k, v in report["capability_status"].items() if v != "AVAILABLE"}
    listed = {c["what"] for c in view["couldnt_check"] if c["kind"] == "capability"}
    assert unavailable and {f"capability {k}" for k in unavailable} <= listed
    assert all(c["reason"] for c in view["couldnt_check"])


def excluded_incident():
    """A Generic pipeline where someone uploaded the log of attempt 2 next to attempt 1's: MISMATCHED_ATTEMPT."""
    from tests.api_helpers import build_api

    api = build_api()
    reg = {"pipeline_id": "billing_export", "platform": "generic", "environment": "development",
           "task_policies": {}}
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    payload = {"pipeline_id": "billing_export", "failure": {"pipeline_id": "billing_export", "execution_id": "run-42",
               "task_id": "export", "attempt_number": 1, "status": "failed",
               "error_message": "psycopg2.OperationalError: connection refused"},
               "manual_evidence": [
                   {"category": "LOG", "description": "worker log, attempt 1", "uploaded_by": "alice",
                    "content": "ERROR psycopg2.OperationalError: connection refused", "attempt_number": 1},
                   {"category": "LOG", "description": "worker log pasted from attempt 2", "uploaded_by": "alice",
                    "content": "INFO export finished", "attempt_number": 2}]}
    r = api.post("/triage", json=payload)
    assert r.status_code == 201, r.text
    return api, r.json()["incident_id"]


def test_excluded_items_are_listed_with_a_plain_reason_and_still_shown():
    api, incident_id = excluded_incident()
    view = view_of(api, incident_id)
    excluded = [i for i in view["items"] if i["excluded_reason"]]
    assert excluded, [(i["description"], i["temporal_label"]) for i in view["items"]]
    for item in excluded:
        assert item["temporal_label"] in ("STALE", "MISMATCHED")
        assert "not used for confidence" in item["excluded_reason"]
        assert any(c["kind"] == "excluded" and c["evidence_id"] == item["evidence_id"] for c in view["couldnt_check"])
    attempt = next(i for i in excluded if "attempt 2" in i["description"])
    assert "attempt 2" in attempt["excluded_reason"] and "attempt 1" in attempt["excluded_reason"]


# ------------------------------------------------------------------ integrity


def test_items_failing_their_integrity_check_are_flagged():
    from database.models import EvidenceRow

    api, incident_id = hero()
    view = view_of(api, incident_id)
    assert all(i["integrity"] == "OK" and not i["flagged"] for i in view["items"])
    target = view["items"][0]["evidence_id"]
    with api.container.db.session() as s:  # a direct database edit of one stored item
        row = s.query(EvidenceRow).filter_by(incident_id=incident_id, evidence_id=target).one()
        row.data = {**row.data, "description": "edited after collection"}
    edited = items_by_id(view_of(api, incident_id))[target]
    assert edited["integrity"] == "MISMATCH" and edited["flagged"]
    assert any("integrity" in label for label in edited["labels"])


# ------------------------------------------------------------------ header and after the fix


def test_header_shows_state_collected_range_and_supersede_links():
    api, _ = guided_api()
    reg = api.get("/pipelines/sales_etl").json()
    api.post("/pipelines/register", who="human-admin", json={**reg, "healing_enabled": False})
    first = diagnose(api)
    api.post("/pipelines/register", who="human-admin", json={**reg, "healing_enabled": True})  # voids the stale plan
    second = diagnose(api)
    old, new = view_of(api, first), view_of(api, second)
    assert old["state"] == "SUPERSEDED" and old["superseded_by"] == second and new["supersedes"] == first
    assert "not acted on" in old["note"] and second in old["note"]
    assert new["collected_from"] <= new["collected_to"]
    assert old["after_fix"] is None


def test_after_the_fix_shows_the_verification_of_the_executed_plan():
    api, incident_id = hero()
    assert view_of(api, incident_id)["after_fix"] is None
    assert accept(api, card_of(api, incident_id)).status_code == 200
    after = view_of(api, incident_id)["after_fix"]
    assert after["verification_status"] == "VERIFIED" and after["execution_status"] == "SUCCESS"
    assert after["verification_depth"] == "STATE_ONLY" and "does not prove the data is correct" in after["caveat"]
    assert after["readings"]  # what the verifier read, as data
