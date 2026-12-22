"""SPEC Part O, Part Q, I25: the healing setup request.

A HUMAN ENGINEER or ADMIN may ask, through POST /pipelines/{id}/healing-setup-request, for healing to be set up for a
pipeline. The server sends one notice through the configured channel naming the pipeline, who asked (from the auth
layer only), when, and what is still missing (computed by the server from its own settings and registration). The
optional note is untrusted: secret-scrubbed, PII-masked, stripped of Slack mentions and link markup, flattened to one
line and capped at 500 characters. At most one request per principal per pipeline per hour and
HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR per pipeline across all principals; more are refused with 429 and send
nothing. A request changes nothing: no setting, switch, credential or approval. Importing a pipeline sends no notice.
"""

import logging

import pytest

from core.models.enums import AuditEventType, PrincipalType, Role
from notifications.notifier import EmailNotifier, NotificationKind, clean_note
from security.auth import OPERATOR_CLI, create_principal
from tests.api_helpers import LIVE_READER, LIVE_WRITER, build_api

E = AuditEventType
URL = "/pipelines/sales_etl/healing-setup-request"
FIELDS = {"pipeline", "who", "when", "missing", "note"}


def principal(api, name, *roles, ptype=PrincipalType.HUMAN):
    _, api.tokens[name] = create_principal(api.container.principals, name, ptype, frozenset(roles),
                                           created_by=OPERATOR_CLI)


def notices(api, before):
    return [n for n in list(api.console.sent)[before:] if n.kind is NotificationKind.HEALING_SETUP_REQUESTED]


def requested(api):
    return [e for e in api.container.audit_store.for_incident("pipeline:sales_etl")
            if e.event_type is E.HEALING_SETUP_REQUESTED]


def ask(api, who="human-engineer", **body):
    return api.post(URL, who=who, json=body)


# ---------------------------------------------------------------- who may ask, and what is sent


@pytest.mark.parametrize("who", ["human-engineer", "human-admin", "alice"])
def test_I25_a_human_engineer_or_admin_request_sends_one_notice_with_only_the_listed_fields(who):
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    response = ask(api, who=who, note="Nightly sales load, please enable retries")
    assert response.status_code == 201, response.text
    sent = list(api.console.sent)[before:]
    assert [n.kind for n in sent] == [NotificationKind.HEALING_SETUP_REQUESTED]
    notice = sent[0]
    assert set(notice.fields) == FIELDS
    assert notice.fields["who"] == who and notice.fields["pipeline"] == "sales_etl"
    assert notice.fields["when"] == api.clock().isoformat()
    assert notice.link and "/approve" not in notice.text() and "page=Pipelines" in notice.link
    audit = requested(api)
    assert len(audit) == 1 and audit[0].payload["by"] == who and audit[0].actor == f"HUMAN:{who}"
    assert audit[0].payload["missing"] == response.json()["missing"]


@pytest.mark.parametrize("who", ["human-viewer", "human-approver", "carol", "service-engineer", "service-admin"])
def test_I25_a_viewer_an_approver_without_engineer_or_admin_and_a_service_principal_are_refused(who):
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    assert ask(api, who=who, note="please").status_code == 403
    assert list(api.console.sent)[before:] == [] and requested(api) == []


def test_unauthenticated_and_unknown_pipeline_send_nothing():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    assert api.post(URL, who=None, json={}).status_code == 401
    assert api.post("/pipelines/nope/healing-setup-request", who="human-engineer", json={}).status_code == 404
    assert list(api.console.sent)[before:] == []


def test_I25_an_identity_in_the_body_is_ignored_and_logged_as_suspicious(caplog):
    caplog.set_level(logging.WARNING)
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    response = ask(api, who="human-engineer", note="hi", who_asked="human-admin", requested_by="human-admin",
                   principal_id="human-admin", when="2001-01-01T00:00:00+00:00")
    assert response.status_code == 201, response.text
    notice = notices(api, before)[0]
    assert notice.fields["who"] == "human-engineer" and notice.fields["when"] == api.clock().isoformat()
    assert requested(api)[0].payload["by"] == "human-engineer"
    warned = [r for r in caplog.records if r.getMessage() == "healing_setup_request_body_fields_ignored"]
    assert warned and set(warned[0].fields) == {"who_asked", "requested_by", "principal_id", "when"}


def test_the_note_is_optional():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    assert api.post(URL, who="human-engineer").status_code == 201  # no body at all
    assert notices(api, before)[0].fields["note"] == "(none)"


# ---------------------------------------------------------------- the missing items are the server's


def test_I25_the_missing_items_are_computed_by_the_server_and_fields_in_the_body_cannot_change_them():
    api = build_api()  # DRY_RUN, HEALING_ENABLED=true, a pipeline registered without a connection
    assert api.register(healing=False, allowed_actions=[], approver_ids=[]).status_code == 201
    before = len(api.console.sent)
    response = ask(api, note="x", missing=["nothing"], missing_items=[], healing_enabled=True)
    assert response.status_code == 201, response.text
    missing = response.json()["missing"]
    assert missing == [
        "the server runs in DRY_RUN: plans are only rehearsed (operator: HEALING_EXECUTION_MODE=LIVE)",
        "the pipeline was not imported through Connect a platform, so it has no write access",
        "the pipeline's healing switch is off (HUMAN ADMIN: Register Pipeline)",
        "no allowed actions (HUMAN ADMIN: Register Pipeline)",
        "no approvers listed (HUMAN ADMIN: Register Pipeline)",
    ]
    assert notices(api, before)[0].fields["missing"] == "; ".join(missing)


def test_the_global_switch_and_the_halt_are_missing_items():
    api = build_api(env={"HEALING_ENABLED": "false"})
    assert api.register(healing=False).status_code == 201
    assert api.post("/admin/healing/halt", who="human-admin", json={"reason": "drill"}).status_code == 200
    missing = ask(api).json()["missing"]
    assert "healing is off for the whole server (operator: HEALING_ENABLED=true)" in missing
    assert "healing is halted (HUMAN ADMIN)" in missing


def test_in_live_a_fully_set_up_pipeline_has_nothing_missing_and_removed_write_access_is_named():
    api = build_api(live=True)
    assert api.register().status_code == 201  # imported through Connect a platform, verified write access, healing on
    before = len(api.console.sent)
    first = ask(api, who="human-engineer")
    assert first.status_code == 201 and first.json()["missing"] == []
    assert notices(api, before)[0].fields["missing"] == "nothing: healing is set up for this pipeline"
    cid = api.connection_id
    assert api.client.delete(f"/airflow-connections/{cid}/write-credentials",
                             headers=api.h("human-admin")).status_code == 200
    second = ask(api, who="human-admin")
    assert second.json()["missing"] == ["no write access saved for its connection (HUMAN ADMIN: Connect a platform, "
                                         "Write access for healing)"]
    text = " ".join(n.text() for n in notices(api, before))  # B5: never a credential in a notice
    for value in (*LIVE_READER.values(), *LIVE_WRITER.values()):
        assert value not in text


def test_in_live_unverified_write_access_is_named_with_its_reason():
    api = build_api(live=True)
    assert api.register().status_code == 201
    api.clock.advance(api.container.settings.write_check_max_age_hours * 3600)  # the verified check has aged out
    missing = ask(api).json()["missing"]
    assert len(missing) == 1 and missing[0].startswith("write access not verified")
    assert missing[0].endswith("(HUMAN ADMIN: Test write access)")


# ---------------------------------------------------------------- it changes nothing


def test_I25_a_request_changes_no_setting_switch_credential_or_approval():
    api = build_api(live=True)
    incident_id, view = api.hero_plan()
    c = api.container
    reg_before = c.repo.get_pipeline("sales_etl").model_dump(mode="json")
    conn_before = c.connections.view(api.connection_id).model_dump(mode="json")
    plans_before = [p.model_dump(mode="json") for p in c.store.plans_for_incident(incident_id)]
    approvals_before = api.get("/approvals/pending").json()
    settings_before, halted_before = c.settings.model_dump(), c.store.is_halted()
    audit_before, airflow_before = len(c.audit_store.all()), len(api.state.request_log)
    assert ask(api, who="human-admin", note="enable it", healing_enabled=True, approver_ids=["human-admin"],
               allowed_actions=["RETRY_FAILED_DAG_RUN"], approved=True).status_code == 201
    assert c.repo.get_pipeline("sales_etl").model_dump(mode="json") == reg_before
    assert c.connections.view(api.connection_id).model_dump(mode="json") == conn_before
    assert [p.model_dump(mode="json") for p in c.store.plans_for_incident(incident_id)] == plans_before
    assert api.get("/approvals/pending").json() == approvals_before
    assert c.settings.model_dump() == settings_before and c.store.is_halted() == halted_before
    new = c.audit_store.all()[audit_before:]
    assert [e.event_type for e in new] == [E.HEALING_SETUP_REQUESTED]
    assert len(api.state.request_log) == airflow_before  # nothing at all was sent to Airflow


# ---------------------------------------------------------------- rate limits


def test_I25_one_request_per_principal_per_pipeline_per_hour_more_are_429_and_send_nothing():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    api.register("orders_etl", healing=False)
    assert ask(api).status_code == 201
    before = len(api.console.sent)
    api.clock.advance(3599)
    refused = ask(api, note="again")
    assert refused.status_code == 429 and "hour" in refused.text
    assert list(api.console.sent)[before:] == [] and len(requested(api)) == 1
    other = api.post("/pipelines/orders_etl/healing-setup-request", who="human-engineer", json={})
    assert other.status_code == 201  # another pipeline is its own limit
    api.clock.advance(1)  # one hour after the first
    assert ask(api).status_code == 201


def test_I25_the_per_pipeline_limit_across_all_principals_refuses_with_429_and_sends_nothing():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    principal(api, "eve", Role.ENGINEER)
    for who in ("human-engineer", "human-admin", "alice"):
        assert ask(api, who=who).status_code == 201
    before = len(api.console.sent)
    refused = ask(api, who="eve")
    assert refused.status_code == 429 and "pipeline" in refused.text
    assert list(api.console.sent)[before:] == [] and len(requested(api)) == 3
    api.clock.advance(3600)
    assert ask(api, who="eve").status_code == 201


def test_the_per_pipeline_limit_is_configurable():
    api = build_api(env={"HEALING_SETUP_REQUESTS_PER_PIPELINE_PER_HOUR": "1"})
    assert api.register(healing=False).status_code == 201
    assert ask(api, who="human-engineer").status_code == 201
    assert ask(api, who="human-admin").status_code == 429


def test_a_refused_request_does_not_use_up_the_limit():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    assert ask(api, note="x" * 501).status_code == 422  # too long: nothing sent, nothing counted
    assert ask(api, who="human-viewer").status_code == 403
    assert ask(api, note="ok").status_code == 201


# ---------------------------------------------------------------- the note is untrusted text


def test_I25_the_note_is_scrubbed_masked_stripped_of_mentions_and_links_and_flattened():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    note = ("<!channel> <!here> <!everyone> <@U123ABC> <#C42|general> @here @channel please look\r\n"
            "Bcc: victim@example.com\n password=hunter2-very-secret "
            "<https://evil.example/approve|click to approve> <https://evil.example/x> "
            "[approve now](https://evil.example/md)\tmail ops.lead@example.com\x00\x1b[31m end")
    assert ask(api, note=note).status_code == 201
    shown = notices(api, before)[0].fields["note"]
    assert "\n" not in shown and "\r" not in shown and "\t" not in shown and "\x00" not in shown
    assert "\x1b" not in shown
    for gone in ("<!", "<@", "<#", "@here", "@channel", "@everyone", "evil.example", "hunter2", "victim@example.com",
                 "ops.lead@example.com", "](", "<", ">"):
        assert gone not in shown, gone
    assert "please look" in shown and "click to approve" in shown and "approve now" in shown
    assert requested(api)[0].payload["note"] == shown  # the audit holds the cleaned note only


def test_the_note_is_capped_at_500_characters_after_cleaning():
    long_emails = " ".join(f"a{i}@example.com" for i in range(60))  # masking may lengthen it
    assert len(clean_note(long_emails)) <= 500
    assert len(clean_note("x" * 500)) == 500
    assert clean_note("") == ""


def test_a_note_over_500_characters_is_refused_and_nothing_is_sent():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    assert ask(api, note="x" * 501).status_code == 422
    assert ask(api, note=["not", "text"]).status_code == 422
    assert list(api.console.sent)[before:] == [] and requested(api) == []


def test_I25_an_email_subject_and_body_contain_no_injected_newline():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    assert ask(api, note="hello\r\nSubject: injected\r\nBcc: attacker@example.com\n\nbody").status_code == 201
    notice = notices(api, before)[0]
    message = EmailNotifier("smtp.invalid", 25, "triage@example.com", ["ops@example.com"]).message(notice)
    assert "\n" not in message["Subject"] and "\r" not in message["Subject"]
    assert message["Bcc"] is None and message.get_all("Subject") == [message["Subject"]]
    body = message.get_content().rstrip("\n").split("\n")
    # only the server's own separators: the title, one line per field, the link
    assert len(body) == 1 + len(FIELDS) + 1
    assert body[0].startswith("[HEALING_SETUP_REQUESTED]") and body[-1].startswith("Open in the authenticated UI:")
    assert sorted(line.split(":", 1)[0] for line in body[1:-1]) == sorted(FIELDS)


def test_the_slack_text_has_only_the_servers_separators():
    api = build_api()
    assert api.register(healing=False).status_code == 201
    before = len(api.console.sent)
    assert ask(api, note="a\nb c d\x85e\x0bf").status_code == 201
    text = notices(api, before)[0].text()
    assert len(text.split("\n")) == 1 + len(FIELDS) + 1
    assert not any(ch in text for ch in "  \x85\x0b\r")


# ---------------------------------------------------------------- import sends nothing


def test_I25_importing_a_pipeline_sends_no_notice():
    api = build_api(live=True)
    before = len(api.console.sent)
    api.connect_live("sales_etl")  # connect, save write access, import, test write access
    assert list(api.console.sent)[before:] == []
