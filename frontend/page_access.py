"""Pages by role (SPEC Part P): which sidebar pages a signed-in principal sees. Presentation only: the API enforces
every role on every request (L5, Part O), whatever the UI shows."""

from typing import Any

READ_PAGES = frozenset({"Overview", "Failed Runs", "Pipelines", "Incident Details", "Evidence Explorer", "Audit Log",
                        "Reports", "Diagnosis Quality", "Settings", "Limits"})
ROLE_PAGES = {"ENGINEER": frozenset({"Connect a platform", "Register Pipeline", "Run Triage"}),
              "APPROVER": frozenset({"Approvals Queue"})}
ADMIN_PAGES = frozenset().union(*ROLE_PAGES.values())  # an ADMIN also sees every role's pages ...
HUMAN_ADMIN_PAGES = frozenset({"Users"})  # ... and, when HUMAN, Users
NOT_AVAILABLE = "That page is not available for your role"
DEFAULT_PAGE = "Overview"


def visible_pages(me: dict[str, Any] | None, pages: list[str]) -> list[str]:
    """The pages ``me`` (GET /me) may see, in sidebar order. Unreadable roles: the read pages only."""
    roles = set((me or {}).get("roles") or [])
    allowed = set(READ_PAGES)
    for role in roles & set(ROLE_PAGES):
        allowed |= ROLE_PAGES[role]
    if "ADMIN" in roles:
        allowed |= ADMIN_PAGES
        if (me or {}).get("principal_type") == "HUMAN":
            allowed |= HUMAN_ADMIN_PAGES
    return [p for p in pages if p in allowed]


def resolve(page: str, visible: list[str]) -> tuple[str, str | None]:
    """The page to open and the note to show: a page this principal may not see opens Overview with NOT_AVAILABLE."""
    if page in visible:
        return page, None
    known = READ_PAGES | ADMIN_PAGES | HUMAN_ADMIN_PAGES
    return DEFAULT_PAGE, NOT_AVAILABLE if page in known else None
