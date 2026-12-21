"""The Delete card on Connect a platform (SPEC Part X): what deleting a connection will do, from the lists the UI already
reads (GET /pipelines, GET /incidents), and the typed-name confirmation. Presentation only: the API decides, refuses
with 409 while a recovery is in flight, and enforces HUMAN ADMIN."""

from dataclasses import dataclass, field
from typing import Any

# Incident states whose plan is QUEUED, RUNNING or UNCERTAIN (the API refuses to delete then) ...
IN_FLIGHT_STATES = frozenset({"EXECUTING", "EXECUTION_UNCERTAIN", "RECONCILING"})
# ... and those whose unexecuted plan (pending or approved) deleting will BLOCK.
WAITING_STATES = frozenset({"PLAN_PROPOSED", "AWAITING_APPROVAL", "APPROVED", "POLICY_VALIDATING", "REVALIDATING"})


@dataclass
class Preview:
    pipelines: list[str] = field(default_factory=list)
    waiting: list[str] = field(default_factory=list)
    in_flight: list[str] = field(default_factory=list)


def preview(connection_id: str, pipelines: list[dict[str, Any]], incidents: list[dict[str, Any]]) -> Preview:
    mine = sorted(p["pipeline_id"] for p in pipelines if p.get("connection_id") == connection_id)
    ours = [i for i in incidents if i.get("pipeline_id") in set(mine)]
    return Preview(pipelines=mine,
                   waiting=sorted(i["incident_id"] for i in ours if i.get("state") in WAITING_STATES),
                   in_flight=sorted(i["incident_id"] for i in ours if i.get("state") in IN_FLIGHT_STATES))


def consequences(p: Preview) -> list[str]:
    names = ", ".join(f"`{name}`" for name in p.pipelines)
    return [
        (f"{len(p.pipelines)} pipeline(s) will be unregistered, with their idempotency and check-task declarations: "
         f"{names}. Importing them again starts from nothing." if p.pipelines else
         "No pipeline is registered from this connection."),
        (f"{len(p.waiting)} incident(s) with a plan waiting for approval or about to run will be BLOCKED." if p.waiting
         else "No plan is waiting for approval."),
        "The read and write credentials, the write-access check and AI consent are wiped. Nothing is sent to Airflow.",
        "Incidents stay readable until retention removes their text; closing, re-checking or approving them is no "
        "longer possible.",
        "This cannot be undone: connecting the same Airflow again creates a new connection.",
    ]


def in_flight_reason(p: Preview) -> str | None:
    if not p.in_flight:
        return None
    return (f"A recovery is in flight for {', '.join(p.in_flight)}: the connection cannot be deleted until it has "
            "finished (reconciliation still needs its read credentials).")


def confirmed(typed: str, name: str) -> bool:
    return bool(name) and typed.strip() == name
