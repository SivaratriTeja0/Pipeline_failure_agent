"""SPEC Part P: Connect a platform shows which Airflow role each account needs, for the connection's Airflow version,
and always shows, beside the write fields, the warning that the write role allows more than clearing. The texts are
fixed in code and appear word for word in the README's "Airflow least-privilege roles"."""

import sys
from pathlib import Path

import httpx

from tests.integration.test_servers_start import api_server, app_for  # noqa: F401 - api_server is a fixture

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
from airflow_roles import READ_ROLE, WRITE_ROLE, WRITE_WARNING, write_role  # noqa: E402


def readme_section() -> str:
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    section = readme.split("## Airflow least-privilege roles", 1)[1].split("\n## ", 1)[0]
    return " ".join(section.split())


def test_every_role_text_is_in_the_readme_word_for_word():
    section = readme_section()
    for text in (READ_ROLE, WRITE_ROLE["v1"], WRITE_ROLE["v2"], WRITE_WARNING):
        assert " ".join(text.split()) in section, text


def test_the_write_role_follows_the_airflow_version():
    assert "Airflow 2" in write_role("v1") and "Airflow 3" not in write_role("v1")
    assert "Airflow 3" in write_role("v2") and "Airflow 2:" not in write_role("v2")
    assert write_role(None) == f"{WRITE_ROLE['v1']} {WRITE_ROLE['v2']}"  # unknown: both, never a guess
    assert "Never Admin" in WRITE_ROLE["v1"]
    for words in ("more than clearing", "pause DAGs", "trigger runs", "delete DAG runs", "only clearTaskInstances",
                  "no one else"):
        assert words in WRITE_WARNING


def test_connect_airflow_shows_the_roles_and_always_the_warning(api_server):
    url, _ = api_server
    created = httpx.post(f"{url}/airflow-connections", headers={"X-Demo-Principal": "demo-engineer"}, timeout=60,
                         json={"name": "Demo", "base_url": "http://fake-airflow", "environment": "development",
                               "username": "env:UI_TEST_AIRFLOW_USERNAME",
                               "password": "env:UI_TEST_AIRFLOW_PASSWORD"})
    assert created.status_code == 201, created.text  # the write fields appear once a connection exists
    at = app_for(url, "Connect a platform", principal="demo-admin")
    captions = [c.value for c in at.caption]
    assert READ_ROLE in captions
    assert any(c in (WRITE_ROLE["v1"], WRITE_ROLE["v2"], write_role(None)) for c in captions), captions
    assert WRITE_WARNING in [w.value for w in at.warning]
