"""SPEC Part P, pages by role: the sidebar shows each principal only the pages its roles can use. Presentation only:
the API enforces every role on every request (L5, Part O)."""

import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
import page_access as pa  # noqa: E402

PAGES = ["Overview", "Connect a platform", "Failed Runs", "Pipelines", "Register Pipeline", "Incident Details",
         "Approvals Queue", "Evidence Explorer", "Audit Log", "Reports", "Diagnosis Quality", "Settings", "Limits",
         "Users", "Run Triage"]
READ = ["Overview", "Failed Runs", "Pipelines", "Incident Details", "Evidence Explorer", "Audit Log", "Reports",
        "Diagnosis Quality", "Settings", "Limits"]


def me(*roles: str, ptype: str = "HUMAN") -> dict:
    return {"principal_id": "x", "principal_type": ptype, "roles": list(roles)}


def test_each_role_sees_exactly_its_pages_in_sidebar_order():
    assert pa.visible_pages(me("VIEWER"), PAGES) == READ
    assert pa.visible_pages(me("ENGINEER"), PAGES) == [p for p in PAGES if p in READ or p in
                                                       ("Connect a platform", "Register Pipeline", "Run Triage")]
    assert pa.visible_pages(me("APPROVER"), PAGES) == [p for p in PAGES if p in READ or p == "Approvals Queue"]
    assert pa.visible_pages(me("ADMIN"), PAGES) == PAGES
    assert len(pa.visible_pages(me("VIEWER"), PAGES)) == 10 and len(pa.visible_pages(me("ENGINEER"), PAGES)) == 13
    assert len(pa.visible_pages(me("APPROVER"), PAGES)) == 11


def test_several_roles_see_every_page_any_of_them_allows():
    assert pa.visible_pages(me("ENGINEER", "APPROVER"), PAGES) == [p for p in PAGES if p != "Users"]


def test_users_needs_a_human_admin():
    assert "Users" not in pa.visible_pages(me("ADMIN", ptype="SERVICE"), PAGES)
    assert "Users" in pa.visible_pages(me("ADMIN"), PAGES)


def test_unreadable_roles_show_only_the_read_pages():
    for unknown in (None, {}, {"roles": None}, me(), me("SOMETHING_ELSE")):
        assert pa.visible_pages(unknown, PAGES) == READ


def test_a_hidden_page_opens_overview_with_the_note():
    visible = pa.visible_pages(me("VIEWER"), PAGES)
    assert pa.resolve("Users", visible) == ("Overview", "That page is not available for your role")
    assert pa.resolve("Reports", visible) == ("Reports", None)
    assert pa.resolve("No such page", visible) == ("Overview", None)  # an unknown name is not a role matter
