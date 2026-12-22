"""SPEC Part P, pages by role, in the running UI: the sidebar lists only the principal's pages; a link to a hidden page
opens Overview with the note; the API still refuses a hidden page's action when it is called directly."""

import httpx
import pytest

from tests.integration.test_servers_start import api_server, app_for  # noqa: F401 - api_server is a fixture

NOTE = "That page is not available for your role"


def sidebar_pages(at) -> list[str]:
    return list(at.sidebar.radio(key="nav").options)


@pytest.mark.parametrize("principal, shown, hidden", [
    ("demo-viewer", ["Overview", "Failed Runs", "Reports", "Limits"],
     ["Connect a platform", "Register Pipeline", "Approvals Queue", "Users"]),
    ("demo-approver-2", ["Overview", "Approvals Queue"], ["Connect a platform", "Register Pipeline", "Users"]),
    ("demo-engineer", ["Connect a platform", "Register Pipeline", "Approvals Queue"], ["Users"]),  # ENGINEER + APPROVER
    ("demo-admin", ["Connect a platform", "Register Pipeline", "Approvals Queue", "Users"], []),
])
def test_the_sidebar_lists_only_the_principals_pages(api_server, principal, shown, hidden):
    url, _ = api_server
    at = app_for(url, "Overview", principal=principal)
    pages = " ".join(sidebar_pages(at))
    for page in shown:
        assert page in pages, (principal, page)
    for page in hidden:
        assert page not in pages, (principal, page)


def test_a_link_to_a_hidden_page_opens_overview_with_the_note(api_server):
    url, _ = api_server
    at = app_for(url, "Overview", principal="demo-admin")
    at.sidebar.radio(key="nav").set_value("Users").run()  # an admin on Users ...
    at.sidebar.selectbox[0].set_value("demo-viewer").run()  # ... then the viewer: Users is not theirs
    assert not at.exception, [e.value for e in at.exception]
    assert at.sidebar.radio(key="nav").value == "Overview"
    assert any(NOTE in i.value for i in at.info), [i.value for i in at.info]


def test_the_api_still_refuses_what_a_hidden_page_would_do(api_server):
    url, _ = api_server
    viewer = {"X-Demo-Principal": "demo-viewer"}
    assert httpx.get(f"{url}/principals", headers=viewer, timeout=60).status_code == 403
    created = httpx.post(f"{url}/airflow-connections", headers=viewer, timeout=60,
                         json={"name": "x", "base_url": "http://fake-airflow", "environment": "development",
                               "username": "u", "password": "p"})
    assert created.status_code == 403
