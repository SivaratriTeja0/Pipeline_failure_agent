"""SPEC B4 "Credential references" and I26 (references part): env: credential references are allowed only from
purpose-split allowlists, never for a server setting, and are checked when saved and again when used.

- CREDENTIAL_ENV_READ_NAMES / CREDENTIAL_ENV_WRITE_NAMES: comma-separated exact names, or a prefix of at least 4
  characters followed by _*. Empty by default, so every reference is refused until the operator lists it.
- Always refused, whatever the lists say: every server setting (B5 and every name the server reads), every name
  beginning AIRFLOW_, NOTIFY_, LLM_, ANTHROPIC_, OPENAI_, SECRETS_, WEBHOOK_, DATABASE_, AUTH_ or CREDENTIAL_, and
  DEMO_ names outside DEMO_MODE.
- Startup refuses a bare *, any other wildcard form, an entry that is or could match a refused name, and a name
  in both lists; it logs the names each list matches (names only, never values).
- Refusals name the variable, never its value; nothing is stored on a refused save and nothing is sent to Airflow
  on a refused use.
"""

import json
import logging
import re
from pathlib import Path

import httpx
import pytest

from api.container import AppContainer
from core.config import ConfigurationError, Settings
from security.secret_store import SecretStore, SecretStoreError
from tests.api_helpers import build_api
from tests.integration.test_guided_fix import KEY, public
from core.models.auth import Principal
from core.models.enums import PrincipalType, Role

ENGINEER = Principal(principal_id="human-engineer", principal_type=PrincipalType.HUMAN,
                     roles=frozenset({Role.ENGINEER}), auth_method="token")  # who presses Test

REPO = Path(__file__).resolve().parents[2]
# Placeholder values (not secrets): each must never appear in a response, log or audit payload.
VALUES = {"KIT_READ_USERNAME": "kit-reader-example", "KIT_READ_PASSWORD": "kit-reader-pw-example",
          "KIT_WRITE_USERNAME": "kit-writer-example", "KIT_WRITE_PASSWORD": "kit-writer-pw-example",
          "UNLISTED_PASSWORD": "unlisted-pw-example",
          "SECRETS_ENCRYPTION_KEY": KEY, "WEBHOOK_SECRET": "webhook-secret-example",
          "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": ""}
LISTS = {"CREDENTIAL_ENV_READ_NAMES": "KIT_READ_USERNAME,KIT_READ_PASSWORD",
         "CREDENTIAL_ENV_WRITE_NAMES": "KIT_WRITE_*"}
READ = {"username": "env:KIT_READ_USERNAME", "password": "env:KIT_READ_PASSWORD"}
WRITE = {"username": "env:KIT_WRITE_USERNAME", "password": "env:KIT_WRITE_PASSWORD"}
HOST = "https://airflow.customer.example"


class Recorder(httpx.BaseTransport):
    """Records every request a connection client sends and answers like a minimal Airflow 2."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path.endswith("/version"):
            return httpx.Response(200, json={"version": "2.10.5", "git_version": None})
        if request.url.path.endswith("/health"):
            return httpx.Response(200, json={"metadatabase": {"status": "healthy"},
                                             "scheduler": {"status": "healthy", "latest_scheduler_heartbeat": None}})
        return httpx.Response(200, json={"dags": [], "total_entries": 0})


def policy(read: str = "", write: str = "", demo_mode: bool = False):
    from security.credential_refs import ReferencePolicy

    return ReferencePolicy.from_env({"CREDENTIAL_ENV_READ_NAMES": read, "CREDENTIAL_ENV_WRITE_NAMES": write},
                                    demo_mode=demo_mode)


def settings(**env: str) -> Settings:
    return Settings.from_env({"DEMO_MODE": "true", **env})


def api_with(env: dict[str, str], *, recorder: Recorder | None = None):
    return build_api(env={**VALUES, **env}, url_resolver=public, connection_transport=recorder or Recorder())


def connect(api, **creds):
    return api.post("/airflow-connections", who="human-engineer", json={
        "name": "Customer Airflow", "base_url": HOST, "environment": "production",
        "username": None, "password": None, "token": None, **creds})


def put_write(api, cid: str, **creds):
    return api.client.put(f"/airflow-connections/{cid}/write-credentials", headers=api.h("human-admin"),
                          json={"username": None, "password": None, "token": None, **creds})


def assert_no_value(text: str) -> None:
    for value in VALUES.values():
        if value:
            assert value not in text


# ---------------------------------------------------------------- the lists (startup)


def test_both_lists_are_empty_by_default_so_every_reference_is_refused():
    from security.credential_refs import CredentialPurpose, CredentialReferenceError

    empty = policy()
    for purpose in CredentialPurpose:
        with pytest.raises(CredentialReferenceError, match="KIT_READ_USERNAME"):
            empty.check("KIT_READ_USERNAME", purpose)


@pytest.mark.parametrize("entry", ["*", "_*", "K_*", "KIT_*", "KIT*", "KIT_READ*", "*_READ", "KIT_READ_**",
                                   "kit_read_*", "KIT_READ_*X", "KIT READ_*", "KIT-READ_*"])
def test_a_bare_star_and_every_other_wildcard_form_is_refused_at_startup(entry):
    with pytest.raises(ConfigurationError, match="CREDENTIAL_ENV_READ_NAMES"):
        AppContainer(settings(CREDENTIAL_ENV_READ_NAMES=entry), {**VALUES, "CREDENTIAL_ENV_READ_NAMES": entry})


def test_a_prefix_of_at_least_four_characters_followed_by_underscore_star_is_accepted():
    from security.credential_refs import CredentialPurpose, CredentialReferenceError

    p = policy(write="KIT_WRITE_*")
    p.check("KIT_WRITE_USERNAME", CredentialPurpose.WRITE)
    p.check("KIT_WRITE_A", CredentialPurpose.WRITE)
    for name in ("KIT_WRITE", "KIT_WRITEX", "KIT_READ_USERNAME"):
        with pytest.raises(CredentialReferenceError):
            p.check(name, CredentialPurpose.WRITE)
    policy(read="ABCD_*")  # exactly four characters before _* is the minimum


@pytest.mark.parametrize("entry", [
    "SECRETS_ENCRYPTION_KEY", "WEBHOOK_SECRET", "DATABASE_URL", "ANTHROPIC_API_KEY", "OPENAI_API_KEY",
    "NOTIFY_SMTP_PASSWORD", "AIRFLOW_WRITE_PASSWORD", "AIRFLOW_PROD_READ_USER", "LLM_MAX_COST_USD", "AUTH_PROVIDER",
    "CREDENTIAL_ENV_READ_NAMES", "HEALING_EXECUTION_MODE", "MAX_LOG_BYTES", "SESSION_TTL_MINUTES", "UI_BASE_URL",
    "DEPLOYMENT_CUSTOMER_ID", "WRITE_CHECK_MAX_AGE_HOURS",
    "AIRFLOW_READ_*", "SECRETS_*", "NOTIFY_SLACK_*", "MAX_LOG_*", "HEALING_*", "AIRF_*_X",
])
def test_an_entry_that_is_or_could_match_a_server_setting_is_refused_at_startup(entry):
    for var in ("CREDENTIAL_ENV_READ_NAMES", "CREDENTIAL_ENV_WRITE_NAMES"):
        with pytest.raises(ConfigurationError, match=var):
            AppContainer(settings(**{var: entry}), {**VALUES, var: entry})


def test_demo_names_may_be_listed_only_in_demo_mode():
    policy(read="DEMO_AIRFLOW_USERNAME", demo_mode=True)
    with pytest.raises(Exception, match="DEMO_"):
        policy(read="DEMO_AIRFLOW_USERNAME", demo_mode=False)
    with pytest.raises(Exception, match="DEMO_"):
        policy(write="DEMO_WRITER_*", demo_mode=False)


@pytest.mark.parametrize("read, write", [
    ("KIT_SHARED_NAME", "KIT_SHARED_NAME"),       # the same exact name
    ("KIT_WRITE_USERNAME", "KIT_WRITE_*"),        # an exact name the other list's prefix matches
    ("KIT_ALL_*", "KIT_ALL_WRITE_*"),             # overlapping prefixes
    ("KIT_ALL_WRITE_*", "KIT_ALL_*"),
])
def test_a_name_that_both_lists_match_is_refused_at_startup(read, write):
    env = {"CREDENTIAL_ENV_READ_NAMES": read, "CREDENTIAL_ENV_WRITE_NAMES": write}
    with pytest.raises(ConfigurationError, match="both"):
        AppContainer(settings(**env), {**VALUES, **env})


def server_env_names() -> set[str]:
    """Every environment variable name the server code reads (env.get("X"), e.get("X"), os.environ[...])."""
    pattern = re.compile(r"""\b(?:env|e|environ|_env|self\.env|self\._env|c\.env|os\.environ)(?:\.get\(|\[)\s*["']"""
                         r"""([A-Z][A-Z0-9_]+)["']""")
    names: set[str] = set()
    for folder in ("api", "core", "security", "notifications", "agent", "actions", "adapters", "database",
                   "tools", "evaluation", "frontend"):
        for path in (REPO / folder).rglob("*.py"):
            names |= set(pattern.findall(path.read_text(encoding="utf-8")))
    return names


def test_every_setting_the_server_reads_is_always_refused_even_when_listed():
    from security.credential_refs import CredentialPurpose, CredentialReferenceError, ReferencePolicy

    names = server_env_names()
    assert {"SECRETS_ENCRYPTION_KEY", "WEBHOOK_SECRET", "DATABASE_URL", "ANTHROPIC_API_KEY",
            "NOTIFY_SMTP_PASSWORD", "AIRFLOW_WRITE_PASSWORD", "LOGIN_ATTEMPTS_PER_MINUTE"} <= names, names
    # B5 settings introduced by the SPEC that the code does not read yet are refused as well
    names |= {"CREDENTIAL_ENV_READ_NAMES", "CREDENTIAL_ENV_WRITE_NAMES", "WRITE_CHECKS_PER_HOUR",
              "WRITE_CHECK_MAX_AGE_HOURS", "DEPLOYMENT_CUSTOMER_ID"}
    unlisted = ReferencePolicy(read_entries=(), write_entries=(), demo_mode=True)
    for name in sorted(names):
        assert unlisted.refusal_reason(name), f"{name} is a server setting but is not always refused"
        with pytest.raises(CredentialReferenceError, match=name):
            unlisted.check(name, CredentialPurpose.READ)


# ---------------------------------------------------------------- matched names printed at startup


def test_startup_logs_the_names_each_list_matches_and_never_a_value(tmp_path):
    records: list[logging.LogRecord] = []

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    handler = Keep()
    logger = logging.getLogger("api.container")
    logger.addHandler(handler)
    try:
        db = {"DATABASE_URL": f"sqlite:///{(tmp_path / 'startup.db').as_posix()}"}  # never the default triage.db
        env = {**VALUES, **LISTS, **db}
        AppContainer(settings(**LISTS, **db), env)
    finally:
        logger.removeHandler(handler)
    found = [r for r in records if r.getMessage() == "credential_reference_names"]
    assert len(found) == 1
    record = found[0]
    assert record.read == ["KIT_READ_PASSWORD", "KIT_READ_USERNAME"]
    assert record.write == ["KIT_WRITE_PASSWORD", "KIT_WRITE_USERNAME"]
    assert_no_value(str(record.__dict__))


# ---------------------------------------------------------------- refused at save


def test_a_listed_read_reference_connects_and_stores_only_the_name():
    recorder = Recorder()
    api = api_with(LISTS, recorder=recorder)
    created = connect(api, **READ)
    assert created.status_code == 201, created.text
    stored = api.container.connections.repo.get(created.json()["connection_id"])
    assert "KIT_READ_PASSWORD" in stored.read_secret
    assert_no_value(created.text + stored.read_secret)


@pytest.mark.parametrize("creds, name", [
    ({"username": "env:KIT_READ_USERNAME", "password": "env:UNLISTED_PASSWORD"}, "UNLISTED_PASSWORD"),
    ({"username": "env:KIT_READ_USERNAME", "password": "env:KIT_WRITE_PASSWORD"}, "KIT_WRITE_PASSWORD"),  # write-only
    ({"username": "env:KIT_READ_USERNAME", "password": "env:SECRETS_ENCRYPTION_KEY"}, "SECRETS_ENCRYPTION_KEY"),
    ({"username": "env:KIT_READ_USERNAME", "password": "env:WEBHOOK_SECRET"}, "WEBHOOK_SECRET"),
    ({"token": "env:ANTHROPIC_API_KEY"}, "ANTHROPIC_API_KEY"),
])
def test_an_unlisted_purpose_mismatched_or_server_reference_is_refused_at_save_and_nothing_is_stored(creds, name):
    recorder = Recorder()
    api = api_with(LISTS, recorder=recorder)
    before = api.get("/airflow-connections").json()
    refused = connect(api, **creds)
    assert refused.status_code == 422, refused.text
    assert name in refused.text
    assert_no_value(refused.text)
    assert api.get("/airflow-connections").json() == before
    assert recorder.requests == []


@pytest.mark.parametrize("creds, name", [
    ({"username": "env:KIT_READ_USERNAME", "password": "env:KIT_WRITE_PASSWORD"}, "KIT_READ_USERNAME"),  # read-only
    ({"username": "env:KIT_WRITE_USERNAME", "password": "env:UNLISTED_PASSWORD"}, "UNLISTED_PASSWORD"),
    ({"username": "env:KIT_WRITE_USERNAME", "password": "env:SECRETS_ENCRYPTION_KEY"}, "SECRETS_ENCRYPTION_KEY"),
])
def test_a_write_reference_must_be_on_the_write_list_and_nothing_is_stored(creds, name):
    api = api_with(LISTS)
    cid = connect(api, **READ).json()["connection_id"]
    refused = put_write(api, cid, **creds)
    assert refused.status_code == 422, refused.text
    assert name in refused.text
    assert_no_value(refused.text)
    assert api.container.connections.view(cid).write_configured is False


def test_a_listed_write_reference_is_saved():
    api = api_with(LISTS)
    cid = connect(api, **READ).json()["connection_id"]
    saved = put_write(api, cid, **WRITE)
    assert saved.status_code == 200, saved.text
    assert api.container.connections.view(cid).write_configured is True
    assert_no_value(saved.text)


def test_demo_names_are_refused_at_save_outside_demo_mode():
    from security.credential_refs import CredentialPurpose, CredentialReferenceError

    p = policy()
    with pytest.raises(CredentialReferenceError, match="DEMO_"):
        p.check("DEMO_AIRFLOW_USERNAME", CredentialPurpose.READ)


def test_the_secret_store_checks_the_purpose_at_seal_and_at_unseal():
    from security.credential_refs import CredentialPurpose

    env = {"KIT_READ_USERNAME": "u-value", "KIT_WRITE_USERNAME": "w-value"}
    store = SecretStore(KEY, env, policy(read="KIT_READ_USERNAME", write="KIT_WRITE_USERNAME"))
    sealed = store.seal({"username": "env:KIT_READ_USERNAME", "password": "typed"}, CredentialPurpose.READ)
    assert store.unseal(sealed, CredentialPurpose.READ)["username"] == "u-value"
    with pytest.raises(SecretStoreError, match="KIT_READ_USERNAME"):
        store.unseal(sealed, CredentialPurpose.WRITE)  # a read reference is never resolved for write
    with pytest.raises(SecretStoreError, match="KIT_READ_USERNAME"):
        store.seal({"username": "env:KIT_READ_USERNAME", "password": "typed"}, CredentialPurpose.WRITE)
    delisted = SecretStore(KEY, env, policy())
    with pytest.raises(SecretStoreError, match="KIT_READ_USERNAME") as err:
        delisted.unseal(sealed, CredentialPurpose.READ)
    assert "u-value" not in str(err.value)


# ---------------------------------------------------------------- refused at use (after a restart with new lists)


def test_a_reference_delisted_after_save_is_refused_at_use_and_nothing_is_sent(tmp_path):
    db = {"DATABASE_URL": f"sqlite:///{(tmp_path / 'refs.db').as_posix()}",
          "DEPLOYMENT_CUSTOMER_ID": "test-deployment"}  # the restart serves the same customer (SPEC A8)
    first = api_with({**LISTS, **db})
    cid = connect(first, **READ).json()["connection_id"]

    # the operator removes the name from the list and restarts the server on the same database
    recorder = Recorder()
    env = {**VALUES, **db, "CREDENTIAL_ENV_READ_NAMES": "KIT_READ_USERNAME", "CREDENTIAL_ENV_WRITE_NAMES": "KIT_WRITE_*"}
    restarted = AppContainer(settings(**{k: v for k, v in env.items() if k.startswith("CREDENTIAL_")}, **db), env,
                             url_resolver=public, connection_transport=recorder)
    result = restarted.connections.test(cid, ENGINEER)
    assert result["ok"] is False and "KIT_READ_PASSWORD" in result["detail"]
    assert_no_value(str(result))
    assert recorder.requests == []


def test_a_reference_whose_variable_is_unset_after_save_is_refused_at_use_and_nothing_is_sent(tmp_path):
    db = {"DATABASE_URL": f"sqlite:///{(tmp_path / 'refs.db').as_posix()}",
          "DEPLOYMENT_CUSTOMER_ID": "test-deployment"}  # the restart serves the same customer (SPEC A8)
    first = api_with({**LISTS, **db})
    cid = connect(first, **READ).json()["connection_id"]
    recorder = Recorder()
    env = {k: v for k, v in {**VALUES, **LISTS, **db}.items() if k != "KIT_READ_PASSWORD"}
    restarted = AppContainer(settings(**LISTS, **db), env, url_resolver=public, connection_transport=recorder)
    result = restarted.connections.test(cid, ENGINEER)
    assert result["ok"] is False and "KIT_READ_PASSWORD" in result["detail"] and "not set" in result["detail"]
    assert recorder.requests == []


# ---------------------------------------------------------------- case, lookalikes, NUL, whitespace


def case_variants(name: str) -> list[str]:
    return [name.lower(), name.title(), name[:1].lower() + name[1:], name[:-1] + name[-1].lower()]


REFUSED_SAMPLES = ["SECRETS_ENCRYPTION_KEY", "WEBHOOK_SECRET", "DATABASE_URL", "ANTHROPIC_API_KEY",
                   "AIRFLOW_WRITE_PASSWORD", "NOTIFY_SMTP_PASSWORD", "UI_BASE_URL", "DEMO_AIRFLOW_USERNAME"]


@pytest.mark.parametrize("name", REFUSED_SAMPLES)
def test_a_refused_name_is_refused_in_every_letter_case_for_every_purpose(name):
    """Names are ASCII upper case only, so no case-folding (Windows environments are case-insensitive) can turn a
    mixed-case reference into a server setting: every other spelling is refused before any lookup."""
    from security.credential_refs import CredentialPurpose, CredentialReferenceError

    p = policy(read="KIT_READ_*", write="KIT_WRITE_*")
    for variant in case_variants(name):
        for purpose in CredentialPurpose:
            with pytest.raises(CredentialReferenceError):
                p.check(variant, purpose)


@pytest.mark.parametrize("entry", ["secrets_encryption_key", "Webhook_Secret", "airflow_read_*", "Kit_Read_*",
                                   "kit_read_username"])
def test_a_list_entry_in_any_letter_case_other_than_upper_is_refused_at_startup(entry):
    with pytest.raises(ConfigurationError, match="CREDENTIAL_ENV_READ_NAMES"):
        AppContainer(settings(CREDENTIAL_ENV_READ_NAMES=entry), {**VALUES, "CREDENTIAL_ENV_READ_NAMES": entry})


LOOKALIKES = ["KIT_READ_USERNAMΕ",          # Greek capital epsilon for E
              "KIT_READ_USERNAME".replace("U", "У"),  # Cyrillic U
              "KIT_WRITE_Ｘ",                  # fullwidth X
              "SECRETS_ENCRYPTION_KEY​",      # zero-width space
              "KIT_READ_USERNAME"]            # Kelvin sign for K


@pytest.mark.parametrize("name", LOOKALIKES)
def test_unicode_lookalikes_are_refused_for_every_purpose(name):
    from security.credential_refs import CredentialPurpose, CredentialReferenceError

    p = policy(read="KIT_READ_*", write="KIT_WRITE_*")
    for purpose in CredentialPurpose:
        with pytest.raises(CredentialReferenceError, match="env:VARIABLE_NAME"):
            p.check(name, purpose)


@pytest.mark.parametrize("name", ["KIT_WRITE_X\n", "KIT_WRITE_X\r\n", "KIT_WRITE_X\x00", "KIT_WRITE_\x00X",
                                  " KIT_WRITE_X", "KIT_WRITE_X ", "KIT_WRITE_X\t", "\nKIT_WRITE_X"])
def test_nul_and_surrounding_whitespace_are_refused_even_where_a_prefix_would_match(name):
    from security.credential_refs import CredentialPurpose, CredentialReferenceError

    p = policy(write="KIT_WRITE_*")
    with pytest.raises(CredentialReferenceError, match="env:VARIABLE_NAME"):
        p.check(name, CredentialPurpose.WRITE)


@pytest.mark.parametrize("entry", ["KIT_READ_X\x00", "KIT\x00READ_*", "KIT_READ_*\x00"])
def test_a_list_entry_with_nul_is_refused_at_startup(entry):
    with pytest.raises(ConfigurationError, match="CREDENTIAL_ENV_READ_NAMES"):
        AppContainer(settings(CREDENTIAL_ENV_READ_NAMES=entry), {**VALUES, "CREDENTIAL_ENV_READ_NAMES": entry})


@pytest.mark.parametrize("value", ["ENV:KIT_READ_USERNAME", "Env:KIT_READ_USERNAME", " env:KIT_READ_USERNAME",
                                   "env: KIT_READ_USERNAME", "env:KIT_READ_USERNAME\n", "\tenv:KIT_READ_USERNAME"])
def test_a_near_miss_reference_is_refused_and_never_stored_as_a_typed_password(value):
    recorder = Recorder()
    api = api_with(LISTS, recorder=recorder)
    before = api.get("/airflow-connections").json()
    refused = connect(api, username=value, password="env:KIT_READ_PASSWORD")
    assert refused.status_code == 422, refused.text
    assert "env:VARIABLE_NAME" in refused.text
    assert api.get("/airflow-connections").json() == before
    assert recorder.requests == []


# ---------------------------------------------------------------- same account: resolved values, not names


@pytest.mark.parametrize("read_env, write_env", [
    ({"KIT_READ_TOKEN": "same-token-example"}, {"KIT_WRITE_TOKEN": "same-token-example"}),
    ({"KIT_READ_USERNAME": "triage_reader", "KIT_READ_PASSWORD": "pw-a-example"},
     {"KIT_WRITE_USERNAME": "TRIAGE_READER", "KIT_WRITE_PASSWORD": "pw-b-example"}),
])
def test_the_same_account_check_compares_resolved_values_not_reference_names(read_env, write_env):
    lists = {"CREDENTIAL_ENV_READ_NAMES": "KIT_READ_*", "CREDENTIAL_ENV_WRITE_NAMES": "KIT_WRITE_*"}
    api = api_with({**lists, **read_env, **write_env})
    read = {k.removeprefix("KIT_READ_").lower(): f"env:{k}" for k in read_env}
    write = {k.removeprefix("KIT_WRITE_").lower(): f"env:{k}" for k in write_env}
    cid = connect(api, **read).json()["connection_id"]
    refused = put_write(api, cid, **write)
    assert refused.status_code == 422, refused.text
    assert "different Airflow account" in refused.text
    for value in (*read_env.values(), *write_env.values()):
        assert value not in refused.text
    assert api.container.connections.view(cid).write_configured is False


# ---------------------------------------------------------------- planted values: responses, logs, audit


def test_planted_referenced_values_never_reach_error_responses_logs_or_the_audit_log(tmp_path):
    from core.logging_setup import JsonFormatter

    planted = {"KIT_READ_USERNAME": "PLANTED-read-user-7f3a", "KIT_READ_PASSWORD": "PLANTED-read-pw-91c2",
               "KIT_WRITE_USERNAME": "PLANTED-write-user-4be1", "KIT_WRITE_PASSWORD": "PLANTED-write-pw-0d5e",
               "UNLISTED_PASSWORD": "PLANTED-unlisted-pw-66aa"}
    lines: list[str] = []

    class Keep(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            lines.append(JsonFormatter().format(record))

    keep = Keep()
    loggers = [logging.getLogger(n) for n in list(logging.root.manager.loggerDict)] + [logging.getLogger()]
    for lg in loggers:
        lg.addHandler(keep)
    try:
        db = {"DATABASE_URL": f"sqlite:///{(tmp_path / 'planted.db').as_posix()}",
              "DEPLOYMENT_CUSTOMER_ID": "test-deployment"}  # the restart serves the same customer (SPEC A8)
        api = api_with({**LISTS, **planted, **db})
        texts = []
        ok = connect(api, **READ)
        cid = ok.json()["connection_id"]
        texts += [ok.text,
                  connect(api, username="env:KIT_READ_USERNAME", password="env:UNLISTED_PASSWORD").text,
                  connect(api, username="env:KIT_READ_USERNAME", password="env:KIT_WRITE_PASSWORD").text,
                  put_write(api, cid, username="env:KIT_READ_USERNAME", password="env:KIT_READ_PASSWORD").text,
                  put_write(api, cid, **WRITE).text,
                  api.post(f"/airflow-connections/{cid}/test").text]
        # use after the read password's variable is gone: refused at use
        env = {k: v for k, v in {**VALUES, **LISTS, **planted, **db}.items() if k != "KIT_READ_PASSWORD"}
        restarted = AppContainer(settings(**LISTS, **db), env, url_resolver=public, connection_transport=Recorder())
        texts.append(str(restarted.connections.test(cid, ENGINEER)))
        audit = json.dumps([e.model_dump(mode="json") for e in api.container.audit_store.all()])
    finally:
        for lg in loggers:
            lg.removeHandler(keep)
    haystacks = {"responses": "\n".join(texts), "logs": "\n".join(lines), "audit": audit}
    assert lines, "the server's own loggers must have been captured"
    for value in planted.values():
        leaks = [name for name, hay in haystacks.items() if value in hay]
        assert leaks == [], f"a planted value leaked into {leaks}"


# ---------------------------------------------------------------- shipped configuration


def test_the_docker_demo_stack_lists_exactly_its_own_references():
    compose = (REPO / "docker-compose.yml").read_text(encoding="utf-8")
    assert "CREDENTIAL_ENV_READ_NAMES: DEMO_AIRFLOW_USERNAME,DEMO_AIRFLOW_PASSWORD" in compose
    assert "CREDENTIAL_ENV_WRITE_NAMES: DEMO_WRITER_USERNAME,DEMO_WRITER_PASSWORD" in compose
    assert "*" not in re.findall(r"CREDENTIAL_ENV_\w+_NAMES: (.*)", compose)[0]


def test_the_live_kit_lists_exactly_the_kit_references_it_uses():
    from demo.live_test import run_hero_live as runner

    source = (REPO / "demo/live_test/run_hero_live.py").read_text(encoding="utf-8")
    used = set(re.findall(r'"env:([A-Z0-9_]+)"', source))
    assert used and all(name.startswith("KIT_") for name in used), used
    fixed = runner.Agent.reference_lists()
    listed = set(fixed["CREDENTIAL_ENV_READ_NAMES"].split(",")) | set(fixed["CREDENTIAL_ENV_WRITE_NAMES"].split(","))
    assert used == listed
    assert not any("*" in entry for entry in listed)


def test_env_example_documents_both_lists_empty():
    example = (REPO / ".env.example").read_text(encoding="utf-8")
    assert re.search(r"^CREDENTIAL_ENV_READ_NAMES=\s*(#.*)?$", example, re.M)
    assert re.search(r"^CREDENTIAL_ENV_WRITE_NAMES=\s*(#.*)?$", example, re.M)
