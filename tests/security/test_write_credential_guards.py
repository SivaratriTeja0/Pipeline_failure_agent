"""Phase 1.2: write access must use a different Airflow account from read access (SPEC B4: separate read and
write credentials).

Found in a rehearsal: write access was saved with the read account's env: references, so the one clear request
went to Airflow as the read-only user and was refused (403) at Accept & fix. Now saving such write access is
refused straight away, whether the two are the same env: names, different names resolving to the same account,
typed values, or the same token. A write env: reference that is not set on the server is refused at save too.
Refusals name fields and variable names, never values, and nothing is stored.
"""

import pytest

from tests.integration.test_guided_fix import guided_api

# Placeholder values for the fake Airflow (not secrets).
ENV = {"LIVE_READ_USERNAME": "triage_reader", "LIVE_READ_PASSWORD": "reader-pw-example",  # check-no-secrets: allow
       "OTHER_NAME_SAME_USER": "Triage_Reader", "LIVE_WRITE_USERNAME": "triage_writer",
       "LIVE_WRITE_PASSWORD": "writer-pw-example", "READ_TOKEN": "tok-read-example",  # check-no-secrets: allow
       "WRITE_TOKEN": "tok-write-example",  # check-no-secrets: allow
       # SPEC B4: references are allowed only from the purpose-split lists
       "CREDENTIAL_ENV_READ_NAMES": "LIVE_READ_USERNAME,LIVE_READ_PASSWORD,READ_TOKEN",
       "CREDENTIAL_ENV_WRITE_NAMES": "OTHER_NAME_SAME_USER,LIVE_WRITE_USERNAME,LIVE_WRITE_PASSWORD,WRITE_TOKEN,"
                                     "NOT_SET_ANYWHERE"}
SECRET_VALUES = [v for k, v in ENV.items() if not k.startswith("CREDENTIAL_")]


def connection(api, **creds) -> str:
    r = api.post("/airflow-connections", who="human-engineer", json={
        "name": "Second Airflow", "base_url": "http://fake-airflow", "environment": "development", **creds})
    assert r.status_code == 201, r.text
    return r.json()["connection_id"]


def put_write(api, cid, **creds):
    body = {"username": None, "password": None, "token": None, **creds}
    return api.client.put(f"/airflow-connections/{cid}/write-credentials", headers=api.h("human-admin"), json=body)


READ_ENV = {"username": "env:LIVE_READ_USERNAME", "password": "env:LIVE_READ_PASSWORD"}


@pytest.mark.parametrize("read, write, reason", [
    # the rehearsal: the read references copied into write access. Since SPEC B4 split the reference lists by
    # purpose, a read-listed name is refused for write before the same-account check runs.
    (READ_ENV, READ_ENV, "not allowed for write credentials"),
    (READ_ENV, {"username": "env:OTHER_NAME_SAME_USER", "password": "env:LIVE_WRITE_PASSWORD"},
     "different Airflow account"),  # different names, same account
    ({"username": "ravi", "password": "pw-read-example"},  # check-no-secrets: allow
     {"username": "ravi", "password": "pw-other-example"},  # check-no-secrets: allow (typed, same user)
     "different Airflow account"),
    ({"token": "env:READ_TOKEN"}, {"token": "env:READ_TOKEN"}, "not allowed for write credentials"),
])
def test_write_access_that_reuses_the_read_account_is_refused_and_nothing_is_stored(read, write, reason):
    api, _ = guided_api(live=False, env=ENV)
    cid = connection(api, **read)
    refused = put_write(api, cid, **write)
    assert refused.status_code == 422, refused.text
    assert reason in refused.text
    for value in SECRET_VALUES:
        assert value not in refused.text
    assert api.container.connections.view(cid).write_configured is False


def test_a_separate_write_account_is_accepted():
    api, _ = guided_api(live=False, env=ENV)
    cid = connection(api, **READ_ENV)
    ok = put_write(api, cid, username="env:LIVE_WRITE_USERNAME", password="env:LIVE_WRITE_PASSWORD")
    assert ok.status_code == 200, ok.text
    assert api.container.connections.view(cid).write_configured is True
    token_cid = connection(api, token="env:READ_TOKEN")
    assert put_write(api, token_cid, token="env:WRITE_TOKEN").status_code == 200


def test_a_write_reference_that_is_not_set_on_the_server_is_refused_at_save():
    api, _ = guided_api(live=False, env=ENV)
    cid = connection(api, **READ_ENV)
    refused = put_write(api, cid, username="env:NOT_SET_ANYWHERE", password="env:LIVE_WRITE_PASSWORD")
    assert refused.status_code == 422 and "NOT_SET_ANYWHERE" in refused.text
    assert api.container.connections.view(cid).write_configured is False


def test_the_docker_demo_stack_has_a_separate_write_account():
    from pathlib import Path

    compose = (Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text(encoding="utf-8")
    assert "DEMO_WRITER_USERNAME:" in compose and "DEMO_WRITER_PASSWORD:" in compose
