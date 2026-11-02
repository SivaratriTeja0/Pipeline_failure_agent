"""What the plan panel and the Accept & fix dialog say about approvals. Presentation only: the API counts approvals
(SPEC L5) and these functions only word what it returned."""

from typing import Any


def not_counted_notes(view: dict[str, Any]) -> list[str]:
    """SPEC L5: each recorded approval that does not count as a distinct person, with why and how to get one."""
    return [n["reason"] for n in view.get("approvals_not_counted") or []]


def after_approval(result: dict[str, Any]) -> str:
    """The message after Approve, from the approve response."""
    if result.get("complete"):
        return "Approval recorded."
    notes = [n["reason"] for n in result.get("not_counted") or []]
    if notes:
        return "Approval recorded. " + " ".join(notes)
    return f"Approval recorded. Waiting for another approver ({result['approvals']} of {result['required']})."


def approvers_line(approver_ids: list[str] | None) -> str:
    """Pipelines: who may approve. The ADMIN role never allows approving (SPEC L5), so an empty list means nobody."""
    return ", ".join(approver_ids or []) or "none: nobody can approve yet (HUMAN ADMIN: Register Pipeline)"
