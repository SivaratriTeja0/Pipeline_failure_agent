"""Phase 8 follow-up: a rerun blocked because its safety is not proven says so, and explains the [triage] marker.

R8 (target write unknown -> UNKNOWN) is unchanged; only the wording on the Solution card changes. UNSAFE keeps the
"could damage data" wording.
"""

from tests.integration.test_guided_fix import card_of, diagnose, guided_api

MARKER = "[triage] target_write=none_confirmed failure_stage=pre_write"


def _strip_markers(api) -> None:
    for log in api.state.logs:
        log["content"] = "\n".join(ln for ln in log["content"].splitlines() if "[triage]" not in ln) + "\n"


def _set_marker(api, line: str) -> None:
    for log in api.state.logs:
        log["content"] = log["content"].replace(MARKER, line)


def test_missing_marker_card_says_safety_is_not_proven_and_explains_the_marker():
    api, _ = guided_api(live=False)
    _strip_markers(api)
    incident_id = diagnose(api)
    report = api.get(f"/triage/{incident_id}").json()
    assert report["rerun_safety"] == "UNKNOWN" and report["remediation_class"] == "BLOCKED"
    assert any(t["rule"] == "R8" and t["matched"] for t in report["rerun_safety_rule_trace"])  # R8 unchanged
    card = card_of(api, incident_id)["card"]
    assert card["fix_type"] == "BLOCKED"
    assert "not proven" in card["headline"] and "damage" not in card["headline"]
    text = " ".join(s["text"] for s in card["steps"])
    assert MARKER in text and "only when it is true" in text
    assert "not proven" in card["what_happens_if_accepted"]
    assert api.state.clears() == []


def test_unsafe_card_keeps_the_damage_wording_and_no_marker_advice():
    api, _ = guided_api(live=False)
    _set_marker(api, "[triage] target_write=committed failure_stage=post_write")
    reg = api.get("/pipelines/sales_etl").json()
    reg["task_policies"]["load"]["idempotent"] = False
    assert api.post("/pipelines/register", who="human-admin", json=reg).status_code == 201
    incident_id = diagnose(api)
    report = api.get(f"/triage/{incident_id}").json()
    assert report["rerun_safety"] == "UNSAFE" and report["remediation_class"] == "BLOCKED"
    card = card_of(api, incident_id)["card"]
    assert card["headline"] == "A retry could damage data, so it is blocked."
    assert all("[triage]" not in s["text"] for s in card["steps"])


def test_a_model_headline_cannot_replace_the_blocked_wording():
    """The headline of a BLOCKED card states a safety fact computed by code, so the LLM draft never overrides it."""
    api, _ = guided_api(live=False)
    _strip_markers(api)
    card = card_of(api, diagnose(api))["card"]
    assert "headline" not in card["llm_written"]
