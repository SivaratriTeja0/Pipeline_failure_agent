"""SPEC B3 (per-connection LLM consent, default off): consent is read immediately before every LLM request. With it
off nothing from that connection's incidents reaches any provider (investigation, re-triage, later cycles, solution
prose); the deterministic path runs and the report says "AI not used: no consent for this connection". Reports made
before a withdrawal stay as they are. Only a HUMAN ADMIN changes consent, audited. The DAG-file excerpt needs both
SEND_CODE_EXCERPT_TO_LLM and consent. Pipelines without a connection follow LLM_CONSENT_WITHOUT_CONNECTION."""

from agent.llm_provider import LLMMode, LLMProvider, LLMRequest, LLMResponse, MockLLMProvider
from core.models.enums import AuditEventType, PrincipalType, Role
from agent.mock_llm import scripted_triage
from tests.api_helpers import build_api, pid
from tests.log_capture import json_logs  # noqa: F401 - a fixture, used by name

NO_CONSENT = "AI not used: no consent for this connection"
NO_CONSENT_ANY = "AI not used: no consent"  # also covers pipelines without a connection


class LiveRecorder(LLMProvider):
    """Stands for a real provider (mode LIVE): records every request it receives, answers with the scripted MOCK."""

    mode = LLMMode.LIVE
    model = "recorder"

    def __init__(self) -> None:
        self.inner = MockLLMProvider(scripted_triage)
        self.requests: list[LLMRequest] = []

    def generate(self, request: LLMRequest) -> LLMResponse:
        self.requests.append(request)
        return self.inner.generate(request)


def live_api(**env):
    recorder = LiveRecorder()
    api = build_api(live=True, provider=recorder, env=env or None)
    assert api.register(healing=True).status_code in (200, 201)
    return api, recorder


def set_consent(api, on: bool, who="human-admin", **extra):
    return api.client.put(f"/airflow-connections/{api.connection_id}/llm-consent", headers=api.h(who),
                          json={"llm_consent": on, **extra})


def report(api, incident_id):
    return api.get(f"/triage/{incident_id}").json()


def test_consent_off_sends_nothing_to_provider():
    api, recorder = live_api()
    [view] = [v for v in api.get("/airflow-connections").json() if v["connection_id"] == api.connection_id]
    assert view["llm_consent"] is False  # off by default
    triaged = api.triage()
    assert triaged.status_code == 201, triaged.text
    assert recorder.requests == []  # neither the investigation nor the solution prose
    body = report(api, triaged.json()["incident_id"])
    assert any(NO_CONSENT in line for line in body["limitations"]), body["limitations"]
    card = api.get(f"/incidents/{triaged.json()['incident_id']}/solution")
    assert card.status_code == 200  # the card is built from deterministic text


def test_consent_on_reaches_the_provider_for_the_investigation_and_the_solution_prose():
    api, recorder = live_api()
    assert set_consent(api, True).status_code == 200
    assert api.triage().status_code == 201
    assert {"investigator", "solution"} <= {r.role for r in recorder.requests}


def test_consent_withdrawn_mid_incident_stops_later_cycles():
    api, recorder = live_api()
    assert set_consent(api, True).status_code == 200
    first = api.triage().json()["incident_id"]
    view = api.plan(first)
    assert api.post(f"/remediation/{view['plan']['remediation_id']}/reject", who="human-admin",
                    json={"reason": "diagnose again"}).status_code == 200
    sent = len(recorder.requests)
    assert sent > 0
    assert set_consent(api, False).status_code == 200
    again = api.triage()  # a re-triage of the same failed run: a new incident in the same chain
    assert again.status_code == 201, again.text
    assert again.json()["incident_id"] != first
    assert len(recorder.requests) == sent  # nothing more reached the provider
    assert any(NO_CONSENT in line for line in report(api, again.json()["incident_id"])["limitations"])


def test_reports_before_withdrawal_unchanged():
    api, recorder = live_api()
    assert set_consent(api, True).status_code == 200
    incident_id = api.triage().json()["incident_id"]
    before = report(api, incident_id)
    card_before = api.get(f"/incidents/{incident_id}/solution").json()
    assert set_consent(api, False).status_code == 200
    assert report(api, incident_id) == before
    assert api.get(f"/incidents/{incident_id}/solution").json() == card_before
    assert not any(NO_CONSENT in line for line in before["limitations"])


def test_consent_change_admin_only_and_audited(json_logs):
    api, _ = live_api()
    for who in ("human-engineer", "human-approver", "alice", pid(PrincipalType.SERVICE, Role.ADMIN)):
        assert set_consent(api, True, who=who).status_code == 403, who
    assert set_consent(api, "yes").status_code == 422  # a strict yes or no
    assert set_consent(api, True, by="mallory").status_code == 200
    assert set_consent(api, False).status_code == 200
    trail = [e for e in api.container.audit_store.for_incident(f"connection:{api.connection_id}")
             if e.event_type is AuditEventType.LLM_CONSENT_CHANGED]
    assert [e.payload["llm_consent"] for e in trail] == [True, False]
    assert all(e.payload["by"] == "human-admin" and e.payload["connection_id"] == api.connection_id for e in trail)
    assert all(e.actor == "HUMAN:human-admin" for e in trail)
    assert "llm_consent_request_fields_ignored" in "\n".join(json_logs)


def test_excerpt_needs_both_switches():
    api, recorder = live_api(SEND_CODE_EXCERPT_TO_LLM="true")  # the excerpt switch on, consent off
    assert api.triage().status_code == 201
    assert recorder.requests == []  # so no excerpt, and nothing else, was sent
    api, recorder = live_api()  # consent on, the excerpt switch off (the default)
    assert set_consent(api, True).status_code == 200
    assert api.triage().status_code == 201
    sent = "".join(str(r.messages) + str(r.context) for r in recorder.requests)
    assert recorder.requests and "DAG_CODE_EXCERPT" not in sent


def test_no_connection_follows_llm_consent_without_connection():
    for allowed, expect_requests in (("false", False), ("true", True)):
        recorder = LiveRecorder()
        api = build_api(provider=recorder, env={"LLM_CONSENT_WITHOUT_CONNECTION": allowed})  # no connection
        assert api.register(healing=False).status_code == 201
        triaged = api.triage()
        assert triaged.status_code == 201, triaged.text
        assert bool(recorder.requests) is expect_requests, allowed
        limitations = report(api, triaged.json()["incident_id"])["limitations"]
        assert any(NO_CONSENT_ANY in line for line in limitations) is not expect_requests
