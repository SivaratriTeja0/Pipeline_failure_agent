"""Distinct people for HIGH risk (SPEC L5, L6; invariant I25).

The server cannot prove that two accounts belong to two people. It refuses to count two approvals that one person
could have arranged through accounts they control:

- two approvers who were both given APPROVER by the same principal;
- an approver who created another counted approver's account, or gave them APPROVER.

Grants made with the CLI are the operator's (OPERATOR_CLI): audited and covered by A8, not by this rule. The count
is the largest set of approvals with no such pair, so an extra approval can only help, never hurt.
"""

from collections.abc import Callable
from itertools import combinations

from core.models.enums import Role
from core.models.remediation import ApprovalRecord
from security.auth import OPERATOR_CLI, PrincipalGrants

_EXACT_UP_TO = 12  # exhaustive search up to this many approvers; beyond, a greedy count (never more than exact)


def arranged_together(a: str, b: str, grants_a: PrincipalGrants, grants_b: PrincipalGrants) -> bool:
    """True when one person could have arranged both approvals: the same (non-CLI) giver of APPROVER, or one
    created the other or gave them APPROVER."""
    giver_a, giver_b = grants_a.granted(Role.APPROVER), grants_b.granted(Role.APPROVER)
    if giver_a == giver_b and giver_a != OPERATOR_CLI:
        return True
    return b in (grants_a.created_by, giver_a) or a in (grants_b.created_by, giver_b)


def countable(approvals: list[ApprovalRecord], grants: Callable[[str], PrincipalGrants]) -> list[ApprovalRecord]:
    """The largest set of these approvals (one per principal) that counts as distinct people."""
    by_principal: dict[str, ApprovalRecord] = {}
    for record in approvals:
        by_principal.setdefault(record.decided_by, record)
    ids = list(by_principal)
    known = {p: grants(p) for p in ids}

    def clean(group: tuple[str, ...]) -> bool:
        return not any(arranged_together(a, b, known[a], known[b]) for a, b in combinations(group, 2))

    if len(ids) <= _EXACT_UP_TO:
        for size in range(len(ids), 0, -1):
            for group in combinations(ids, size):
                if clean(group):
                    return [by_principal[p] for p in group]
        return []
    chosen: list[str] = []
    for p in ids:
        if clean((*chosen, p)):
            chosen.append(p)
    return [by_principal[p] for p in chosen]


HOW_TO_COUNT = ("Another approval must come from an approver whose APPROVER role was given by someone else: another "
                "HUMAN ADMIN, or the operator with the CLI. Giving the role again to the same person does not change "
                "who gave it.")


def why_together(a: str, b: str, grants_a: PrincipalGrants, grants_b: PrincipalGrants) -> str | None:
    """Display only (SPEC L5): the reason arranged_together is true for a counted approver a and an uncounted b."""
    giver_a, giver_b = grants_a.granted(Role.APPROVER), grants_b.granted(Role.APPROVER)
    if giver_a == giver_b and giver_a != OPERATOR_CLI:
        return f"{a} and {b} were both given APPROVER by {giver_a}"
    if giver_b == a:
        return f"{a} gave {b} APPROVER"
    if grants_b.created_by == a:
        return f"{a} created {b}'s account"
    if giver_a == b:
        return f"{b} gave {a} APPROVER"
    if grants_a.created_by == b:
        return f"{b} created {a}'s account"
    return None


def not_counted(approvals: list[ApprovalRecord], grants: Callable[[str], PrincipalGrants]) -> list[dict[str, str]]:
    """Display only (SPEC L5): each recorded approval left out by countable, with why and how to get one that counts.
    It reads the same rule and changes no count; the earlier approvals are the ones shown as counted."""
    approvals = sorted(approvals, key=lambda r: r.decided_at)
    counted = [r.decided_by for r in countable(approvals, grants)]
    out: list[dict[str, str]] = []
    for record in approvals:
        p = record.decided_by
        if p in counted or any(o["principal_id"] == p for o in out):
            continue
        reason = next((why for c in counted if (why := why_together(c, p, grants(c), grants(p)))), None)
        out.append({"principal_id": p, "reason": f"{p}'s approval is recorded but does not count as a second "
                    f"person: {reason or 'it was arranged together with another approval'}. {HOW_TO_COUNT}"})
    return out
