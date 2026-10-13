"""How an incident's state is labelled and grouped in the UI (display only; no Streamlit, so it is testable).

The API marks an incident ``dry_run_complete`` when it ended only because a DRY_RUN finished
(core/remediation/outcome.py). Such an incident is still ESCALATED; the label says so, in a neutral tone, and it is
counted separately from incidents that need a human. Every other state keeps its usual tone.
"""

from typing import Any

URGENT_STATES = ("EXECUTION_UNCERTAIN", "RECONCILING", "ESCALATED", "BLOCKED")
STATE_TONES = {"ESCALATED": "red", "BLOCKED": "red", "EXECUTION_UNCERTAIN": "red", "RECONCILING": "amber"}
DRY_RUN_HINT = "Dry run complete: nothing was sent to Airflow; a person takes it from here."


def is_dry_run_end(state: str | None, dry_run_complete: Any) -> bool:
    return state == "ESCALATED" and dry_run_complete is True


def state_label(state: str, dry_run_complete: Any = False) -> tuple[str, str]:
    """(text, tone) for an incident state; the real state is always part of the text."""
    if is_dry_run_end(state, dry_run_complete):
        return f"{state} (dry run complete)", "blue"
    return state, STATE_TONES.get(state, "")


def split_attention(incidents: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(needs a human, finished dry runs). A dry run counts as finished only when the API says it was the sole
    reason the incident ended."""
    urgent, dry_runs = [], []
    for incident in incidents:
        if is_dry_run_end(incident.get("state"), incident.get("dry_run_complete")):
            dry_runs.append(incident)
        elif incident.get("state") in URGENT_STATES:
            urgent.append(incident)
    return urgent, dry_runs
