"""Declared check tasks in the UI (SPEC L9a): the verification panel's table. Pure, so it is unit-tested; the
Streamlit app (which runs on import) only draws what this returns."""

from typing import Any

CHECK_CAVEAT_TEXT = "A passing check does not prove data correctness"
CHECK_OUTCOME_WORDS = {"PASSED": "passed after the fix", "FAILED": "failed after the fix",
                       "PENDING": "could not confirm the data", "ABSENT": "declaration does not count",
                       "NOT_REQUIRED": "not required (covered tasks not cleared)"}


def declared_check_rows(result: dict[str, Any]) -> list[dict[str, str]]:
    """Each check task, the tasks it covers, and what it showed. Every value is code-written or an identifier, and
    the caller shows them in a table only."""
    return [{"check task": c["check_task"], "covers": ", ".join(c.get("covered_task_ids") or []),
             "result": CHECK_OUTCOME_WORDS.get(c["outcome"], c["outcome"]), "why": c.get("reason") or "",
             "declared by": f"{c.get('declared_by') or '?'} on {c.get('declared_on') or '?'}",
             "declaration": c.get("declaration_id") or ""}
            for c in result.get("declared_checks") or []]


def check_caveat_line() -> str:
    """Shown under the table every time a check is shown."""
    return f"{CHECK_CAVEAT_TEXT}: it shows only that the owner's own check passed."
