"""How an incident's state is labelled and grouped in the UI (display only; no Streamlit, so it is testable).

The API marks an incident ``dry_run_complete`` when it ended only because a DRY_RUN finished. That flag comes from
the one shared decision, core/remediation/outcome.py::ended_by_dry_run_only. Such an incident is shown as
"Dry run: nothing sent" in a neutral tone and counted apart from incidents that need a human. It is never shown
or counted as resolved, even after a person closes it. Every other state keeps its usual tone.
"""

from typing import Any

URGENT_STATES = ("EXECUTION_UNCERTAIN", "RECONCILING", "ESCALATED", "BLOCKED")
STATE_TONES = {"ESCALATED": "red", "BLOCKED": "red", "EXECUTION_UNCERTAIN": "red", "RECONCILING": "amber"}
DRY_RUN_LABEL = "Dry run: nothing sent"
DRY_RUN_HINT = "Nothing was sent to Airflow; a person decides next steps."
_DRY_RUN_STATES = {"ESCALATED": "ESCALATED", "RESOLVED": "closed by a person"}


def is_dry_run_end(state: str | None, dry_run_complete: Any) -> bool:
    return state in _DRY_RUN_STATES and dry_run_complete is True


def state_label(state: str, dry_run_complete: Any = False) -> tuple[str, str]:
    """(text, tone) for an incident state. A dry-run end names the dry run first and never says "resolved"."""
    if is_dry_run_end(state, dry_run_complete):
        return f"{DRY_RUN_LABEL} ({_DRY_RUN_STATES[state]})", "blue"
    return state, STATE_TONES.get(state, "")


def split_attention(incidents: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(needs a human, finished dry runs)."""
    urgent, dry_runs = [], []
    for incident in incidents:
        if is_dry_run_end(incident.get("state"), incident.get("dry_run_complete")):
            dry_runs.append(incident)
        elif incident.get("state") in URGENT_STATES:
            urgent.append(incident)
    return urgent, dry_runs


def resolved_count(incidents: list[dict[str, Any]]) -> int:
    """RESOLVED incidents, not counting a dry run a person closed by hand."""
    return sum(1 for i in incidents
               if i.get("state") == "RESOLVED" and not is_dry_run_end("RESOLVED", i.get("dry_run_complete")))


def incident_badges(state: str, remediation_class: str) -> list[str]:
    """Which header badges Incident Details shows: the state, and the class unless it reads the same as the state
    (MANUAL_FIX_REQUIRED or NO_ACTION_REQUIRED twice in a row)."""
    return ["state"] if state == remediation_class else ["state", "class"]


def chain_result_text(result: dict[str, Any]) -> str:
    """GET /audit/verify, as a sentence (Audit Log)."""
    if result.get("valid"):
        n = result.get("checked", 0)
        if n == 1:
            return "The audit chain is intact: the 1 event was checked and was not edited or deleted."
        return f"The audit chain is intact: all {n} events were checked and none was edited or deleted."
    why = f" ({result['reason']})" if result.get("reason") else ""
    return (f"The audit chain is broken at event {result.get('broken_at_seq')}{why}: an event from there on was "
            "edited, deleted or added outside the agent. Keep the database as it is and find out who changed it.")
