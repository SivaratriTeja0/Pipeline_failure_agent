"""B-09 (P1): every incident starts with INCIDENT_CREATED, including one opened by re-triage (SPEC Part N), so the
hero audit sequence (Part R) holds on the re-triage path, and both incidents carry linking audit events.

Found in the 2026-10-15 live rehearsal: an incident opened by "Diagnose again" began FAILURE_RECEIVED ->
INCIDENT_STATE_CHANGED, because INCIDENT_CREATED was written only for investigation cycle 1, and a re-triaged
incident's first cycle continues the chain's count.
"""

from tests.healing_helpers import HERO_HEALING_AUDIT, build, is_subsequence
from tests.integration.test_guided_fix import accept, card_of, diagnose, guided_api


def events(api, incident_id):
    return list(api.container.audit_store.for_incident(incident_id))


def types(api, incident_id) -> list[str]:
    return [e.event_type.value for e in events(api, incident_id)]


def register(api, **changes) -> None:
    reg = api.get("/pipelines/sales_etl").json()
    r = api.post("/pipelines/register", who="human-admin", json={**reg, **changes})
    assert r.status_code == 201, r.text


def retriaged_and_healed(api):
    """Diagnosed with healing off; healing turned on (the stale plan is voided); diagnosed again; accepted."""
    register(api, healing_enabled=False)
    first = diagnose(api)
    register(api, healing_enabled=True)
    second = diagnose(api)
    assert second != first
    assert accept(api, card_of(api, second)).status_code == 200
    return first, second


def test_every_incident_starts_with_failure_received_then_incident_created():
    api, _ = guided_api()
    first, second = retriaged_and_healed(api)
    for incident_id in (first, second):
        assert types(api, incident_id)[:2] == ["FAILURE_RECEIVED", "INCIDENT_CREATED"], incident_id
        assert types(api, incident_id).count("INCIDENT_CREATED") == 1


def test_the_hero_audit_sequence_holds_on_the_retriage_path():
    api, _ = guided_api()
    _, second = retriaged_and_healed(api)
    assert is_subsequence(HERO_HEALING_AUDIT, types(api, second)), types(api, second)
    assert api.get(f"/triage/{second}").status_code == 200 and len(api.state.clears()) == 1


def test_superseded_and_superseding_incidents_carry_linking_audit_events():
    api, _ = guided_api()
    first, second = retriaged_and_healed(api)
    old = [e for e in events(api, first) if e.event_type.value == "INCIDENT_SUPERSEDED"]
    assert [e.payload.get("superseded_by") for e in old] == [second]
    created = next(e for e in events(api, second) if e.event_type.value == "INCIDENT_CREATED")
    assert created.payload.get("supersedes") == first
    new = [e for e in events(api, second) if e.event_type.value == "INCIDENT_SUPERSEDED"]
    assert [e.payload.get("supersedes") for e in new] == [first]
    # the incident records link both ways too
    old_rec, new_rec = api.container.store.get_incident(first), api.container.store.get_incident(second)
    assert old_rec.superseded_by == second and new_rec.supersedes == first


def test_the_audit_chain_verifies_after_retriage():
    from core.remediation.audit import verify_audit_chain

    api, _ = guided_api()
    retriaged_and_healed(api)
    assert api.get("/audit/verify").json()["valid"] is True
    assert verify_audit_chain(list(api.container.audit_store.all())).valid


def test_reinvestigating_the_same_incident_writes_no_second_incident_created():
    h = build(clear_behavior="fail_again", mutate=lambda s: setattr(s, "post_failure_pool_success", True))
    first = h.approve("alice")
    assert first.reinvestigation is not None  # cycle 2 of the same incident
    assert h.audit_types().count("INCIDENT_CREATED") == 1
