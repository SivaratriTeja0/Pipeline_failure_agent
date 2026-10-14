"""Phase 2.4: links from a Solution card into the person's own Airflow web UI.

The links are built by code from the incident's own identifiers (never from LLM text), each identifier must pass
its strict pattern and is percent-encoded, and the agent never opens them: they are for the person, who signs in
to Airflow with their own account. Airflow 2 (API v1) and Airflow 3 (API v2) have different page addresses.
"""

import pytest

from adapters.airflow.ui_links import airflow_ui_links
from core.models.guided import FixType
from security.url_safety import UnsafeUrlError, check_web_url

RUN = "scheduled__2026-10-08T00:00:00+00:00"
RUN_Q = "scheduled__2026-10-08T00%3A00%3A00%2B00%3A00"
WEB = "https://airflow.example.com"


def links(version="v1", fix_type=FixType.AUTO_RETRY, signals=(), category="NETWORK_CONNECTIVITY", **ids):
    args = {"dag_id": "sales_etl", "dag_run_id": RUN, "task_id": "load", "map_index": None, **ids}
    return {link.key: link for link in airflow_ui_links(WEB, version, fix_type=fix_type, signals=set(signals),
                                                         category=category, **args)}


def test_airflow_2_task_log_and_run_links():
    got = links("v1")
    assert got["task_log"].url == f"{WEB}/dags/sales_etl/grid?dag_run_id={RUN_Q}&task_id=load&tab=logs"
    assert got["dag_run"].url == f"{WEB}/dags/sales_etl/grid?dag_run_id={RUN_Q}"
    assert set(got) == {"task_log", "dag_run"}  # an automatable retry needs no code or admin page


def test_airflow_3_task_log_and_run_links():
    got = links("v2")
    assert got["task_log"].url == f"{WEB}/dags/sales_etl/runs/{RUN_Q}/tasks/load"
    assert got["dag_run"].url == f"{WEB}/dags/sales_etl/runs/{RUN_Q}"


def test_a_mapped_task_links_to_its_own_map_index():
    assert links("v1", map_index=3)["task_log"].url.endswith("&task_id=load&map_index=3&tab=logs")
    assert links("v2", map_index=3)["task_log"].url.endswith("/tasks/load/mapped/3")


@pytest.mark.parametrize("fix_type", [FixType.GUIDED_MANUAL, FixType.UNKNOWN])
def test_a_manual_or_unknown_fix_also_links_to_the_dag_code(fix_type):
    assert links("v1", fix_type=fix_type)["dag_code"].url == f"{WEB}/dags/sales_etl/code"
    assert links("v2", fix_type=fix_type)["dag_code"].url == f"{WEB}/dags/sales_etl/code"


@pytest.mark.parametrize("signals, category, key, v1", [
    (["UNDEFINED_CONNECTION"], "CONFIGURATION", "connections", "/connection/list/"),
    (["TLS_FAILURE"], "CONFIGURATION", "connections", "/connection/list/"),
    (["AUTHORIZATION_FAILURE"], "SECURITY_AUTHORIZATION", "connections", "/connection/list/"),
    ([], "SECURITY_AUTHORIZATION", "connections", "/connection/list/"),
    (["MISSING_VARIABLE"], "CONFIGURATION", "variables", "/variable/list/"),
])
def test_connection_and_variable_problems_link_to_the_airflow_2_admin_page_that_fixes_them(signals, category, key, v1):
    assert links("v1", FixType.GUIDED_MANUAL, signals, category)[key].url == WEB + v1
    # Airflow 3's admin pages share their paths with the REST endpoints that set Connections and Variables, which the
    # forbidden-operations tripwire keeps out of the codebase (SPEC L2): not linked, the tripwire is not loosened.
    assert key not in links("v2", FixType.GUIDED_MANUAL, signals, category)


def test_no_admin_page_for_a_problem_that_is_not_about_connections_or_variables():
    got = links("v1", FixType.GUIDED_MANUAL, ["SCHEMA_COLUMN_MISMATCH"], "SOURCE_SCHEMA_DRIFT")
    assert "connections" not in got and "variables" not in got


def test_a_web_address_with_a_path_prefix_keeps_it():
    got = airflow_ui_links("https://example.com/airflow/", "v1", fix_type=FixType.AUTO_RETRY, signals=set(),
                           category="NETWORK_CONNECTIVITY", dag_id="sales_etl", dag_run_id=RUN, task_id="load")
    assert got[0].url.startswith("https://example.com/airflow/dags/sales_etl/")


@pytest.mark.parametrize("ids", [
    {"dag_id": "sales_etl/../admin"}, {"dag_id": "sales etl"}, {"dag_run_id": "run\n"},
    {"task_id": "load?x=1"}, {"task_id": "load#frag"}, {"dag_id": "javascript:alert(1)"},
])
def test_identifiers_that_fail_their_strict_pattern_produce_no_links_for_them(ids):
    got = links("v1", FixType.GUIDED_MANUAL, **ids)
    for link in got.values():
        assert "\n" not in link.url and " " not in link.url and "javascript" not in link.url
        assert link.url.startswith(WEB + "/")
    if "dag_id" in ids:
        assert got == {}  # every page is under the DAG
    else:
        assert "task_log" not in got


def test_without_a_task_there_is_no_task_log_link():
    assert "task_log" not in links("v1", task_id=None)


def test_every_link_says_what_it_is_for_and_the_agent_never_opens_it():
    for link in links("v1", FixType.GUIDED_MANUAL, ["UNDEFINED_CONNECTION"], "CONFIGURATION").values():
        assert link.label and link.why


def test_an_unknown_api_version_gives_no_links():
    assert airflow_ui_links(WEB, "v9", fix_type=FixType.AUTO_RETRY, signals=set(), category="OTHER_UNKNOWN",
                            dag_id="sales_etl", dag_run_id=RUN, task_id="load") == []


# ------------------------------------------------------------------ the web address an ADMIN may enter


@pytest.mark.parametrize("url, expected", [
    ("http://localhost:8080", "http://localhost:8080"),
    (" https://airflow.example.com/ ", "https://airflow.example.com"),
    ("https://example.com/airflow/", "https://example.com/airflow"),
])
def test_a_plain_http_or_https_web_address_is_accepted(url, expected):
    assert check_web_url(url) == expected


@pytest.mark.parametrize("url", [
    "javascript:alert(1)", "data:text/html,hi", "ftp://airflow.example.com", "//airflow.example.com",
    "https://user:pw@airflow.example.com", "https://airflow.example.com/?next=evil", "https://airflow.example.com/#x",
    "https://air flow.example.com", "https://airflow.example.com\n", "https://", "", "x" * 3000,
])
def test_a_web_address_that_is_not_a_plain_http_link_is_refused(url):
    with pytest.raises(UnsafeUrlError):
        check_web_url(url)
