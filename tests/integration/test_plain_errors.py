"""Plain errors (new-user improvements): every refusal says what went wrong in plain words, and the ones only the
server's operator can fix end with "ask the person who runs this agent".

- Connect's URL refusals name the rule, never echo the host, and ask the operator only for a host that a server
  setting could allow (private or loopback);
- credential refusals that need a server change (no SECRETS_ENCRYPTION_KEY, an env: reference not listed, a variable
  not set, a key that cannot decrypt) keep their specifics (SPEC B4: the variable name, never its value) and ask the
  operator; ones the user can fix (a malformed reference) do not;
- reading a connection's DAGs or failed runs answers with the check's fixed reasons, never the exception's text;
- the server-wide healing switch on the Solution card asks the operator;
- in the UI, a 5xx and an unreachable API ask the operator.
"""

import socket
import sys
from pathlib import Path

import httpx
import pytest

from security.url_safety import system_resolver
from tests.api_helpers import build_api
from tests.integration.test_guided_fix import GUIDED_READER, guided_api

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "frontend"))
from api_client import ApiError  # noqa: E402

ASK = "ask the person who runs this agent"


def connect(api, base_url="https://airflow.customer.example", **creds):
    return api.post("/airflow-connections", who="human-engineer", json={
        "name": "Plain", "base_url": base_url, "environment": "production", **(creds or GUIDED_READER)})


def resolving_to(*addresses):
    return lambda host, port: list(addresses)


# ---------------------------------------------------------------- URL refusals


@pytest.mark.parametrize("address, reason, text, asks", [
    ("10.1.2.3", "url_private", "this address is on a private or internal network, which this server allows only "
                                "for hosts it lists (AIRFLOW_ALLOWED_HOSTS)", True),
    ("127.0.0.1", "url_loopback", "this address points at the agent's own server, which is allowed only in a demo "
                                  "for a listed host", True),
    ("169.254.169.254", "url_metadata", "this is a link-local or cloud-metadata address, which is never allowed",
     False),
    ("0.0.0.0", "url_reserved", "this is an unspecified, multicast or reserved address, which is never allowed",
     False),
])
def test_url_refusals_are_plain_echo_no_host_and_ask_the_operator_only_when_a_setting_could_allow_it(
        address, reason, text, asks):
    api = build_api(live=True, url_resolver=resolving_to(address))
    refused = connect(api, base_url="https://airflow.internal.example")
    assert refused.status_code == 422
    body = refused.json()
    assert body["reason"] == reason
    assert body["detail"] == text + (f": {ASK}." if asks else ".")
    assert "airflow.internal.example" not in refused.text and address not in refused.text


def test_a_host_that_cannot_be_found_is_the_users_to_fix(monkeypatch):
    def no_such_host(*args, **kwargs):
        raise socket.gaierror("no such host")
    monkeypatch.setattr(socket, "getaddrinfo", no_such_host)  # the real resolver, with DNS answering "no such host"
    api = build_api(live=True, url_resolver=system_resolver)
    refused = connect(api, base_url="https://host.invalid")
    assert refused.status_code == 422 and refused.json()["reason"] == "url_unresolvable"
    assert refused.json()["detail"] == "the Airflow host could not be found from this server: check the URL."
    assert ASK not in refused.text


@pytest.mark.parametrize("url, reason", [("ftp://airflow.example", "url_invalid"),
                                         ("https://user:pw@airflow.example", "url_invalid"),
                                         ("https://airflow.example/?x=1", "url_invalid")])
def test_a_malformed_url_says_what_is_wrong_and_does_not_ask_the_operator(url, reason):
    api = build_api(live=True)
    refused = connect(api, base_url=url)
    assert refused.status_code == 422 and refused.json()["reason"] == reason
    assert ASK not in refused.text and "pw" not in refused.text


# ---------------------------------------------------------------- credentials needing a server change


def test_no_encryption_key_asks_the_operator():
    api = build_api(env={"SECRETS_ENCRYPTION_KEY": ""})
    api.container.connections._transport = api.container.fake_read_http._transport
    refused = connect(api, base_url="http://fake-airflow")
    assert refused.status_code == 422
    assert refused.json()["detail"] == (
        "username: this server cannot store typed credentials (it has no SECRETS_ENCRYPTION_KEY); use an "
        f"env:VARIABLE_NAME reference instead: {ASK}.")


def test_an_unlisted_reference_and_an_unset_variable_name_the_variable_and_ask_the_operator():
    api, _ = guided_api(live=False, env={"CREDENTIAL_ENV_READ_NAMES": "SET_READ_USER,UNSET_READ_PASSWORD",
                                         "SET_READ_USER": "reader-x"})
    unlisted = connect(api, base_url="http://fake-airflow", username="env:SET_READ_USER",
                       password="env:OTHER_PASSWORD")
    assert unlisted.status_code == 422
    assert "env:OTHER_PASSWORD" in unlisted.text and "CREDENTIAL_ENV_READ_NAMES" in unlisted.text
    assert unlisted.json()["detail"].endswith(f": {ASK}.")
    unset = connect(api, base_url="http://fake-airflow", username="env:SET_READ_USER",
                    password="env:UNSET_READ_PASSWORD")
    assert unset.status_code == 422 and "UNSET_READ_PASSWORD" in unset.text and "not set" in unset.text
    assert unset.json()["detail"].endswith(f": {ASK}.")
    assert "reader-x" not in unlisted.text + unset.text  # a value is never shown


def test_a_malformed_reference_is_the_users_to_fix():
    api, _ = guided_api(live=False)
    refused = connect(api, base_url="http://fake-airflow", username="ENV:READER", password="x")
    assert refused.status_code == 422 and "env:VARIABLE_NAME" in refused.text and ASK not in refused.text


def test_a_reference_refused_by_name_is_never_allowed_and_does_not_ask():
    api, _ = guided_api(live=False, env={"CREDENTIAL_ENV_READ_NAMES": "SAFE_READ_USER"})
    refused = connect(api, base_url="http://fake-airflow", username="env:SAFE_READ_USER",
                      password="env:SECRETS_ENCRYPTION_KEY")
    assert refused.status_code == 422 and ASK not in refused.text


# ---------------------------------------------------------------- reading a connection


@pytest.mark.parametrize("path", ["dags", "failed-runs"])
def test_reading_a_connection_answers_with_a_fixed_plain_reason(path):
    api, cid = guided_api(live=False)
    original = api.container.connections._http

    def http(base_url, creds, *, write):
        if write:
            return original(base_url, creds, write=write)
        return httpx.Client(base_url=base_url, transport=httpx.MockTransport(
            lambda r: httpx.Response(401, json={"detail": "secret body text"})))
    api.container.connections._http = http
    api.container.connections._runtimes.clear()
    api.container.connections._dag_cache.clear()  # setup listed the built-in fake's DAGs; this is another Airflow
    response = api.get(f"/airflow-connections/{cid}/{path}")
    reason = "Airflow did not accept these credentials (401): check the username and password, or the token"
    if path == "dags":
        assert response.status_code == 502
        assert response.json()["detail"] == f"Airflow could not be read: {reason}."
    else:  # failed runs are listed per pipeline; a pipeline that cannot be read is named with its reason
        assert response.status_code == 200 and response.json()["errors"] == [f"sales_etl: {reason}"]
    assert "AirflowAuthError" not in response.text and "secret body text" not in response.text
    assert "/dags" not in response.text  # no request path either


# ---------------------------------------------------------------- the Solution card and the UI


def test_the_server_wide_healing_switch_asks_the_operator():
    api = build_api(env={"HEALING_ENABLED": "false"})
    incident_id, _ = api.hero_plan()
    reasons = api.get(f"/incidents/{incident_id}/solution").json()["healing_off_reasons"]
    assert f"healing is turned off for the whole server (HEALING_ENABLED is false): {ASK}" in reasons


@pytest.mark.parametrize("status", [500, 502, 503])
def test_a_server_error_in_the_ui_asks_the_operator(status):
    text = ApiError(status, "authentication provider unavailable", "/x").describe("http://api")
    assert text.endswith(f"If it keeps happening, {ASK}.")


@pytest.mark.parametrize("status", [401, 403, 409, 422, 429])
def test_a_client_error_in_the_ui_does_not(status):
    assert ASK not in ApiError(status, "nope", "/x").describe("http://api")
