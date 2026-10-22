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
