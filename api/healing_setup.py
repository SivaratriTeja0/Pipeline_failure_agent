"""SPEC Part Q: the healing setup request. What is still missing for healing is computed here, by the server, from
its own settings and the pipeline's registration at that moment; nothing in a request can add to or change it. The
request changes nothing: it only sends one notice and writes one audit event (api/routes.py)."""

import threading
from collections import defaultdict, deque
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any

from core.config import Settings
from core.models.guided import AirflowConnectionView
from core.models.pipeline import PipelineRegistration

WINDOW = timedelta(hours=1)
PER_PRINCIPAL = 1  # SPEC Part Q: one request per pipeline per principal per hour


CHECKLIST_NOTE = ("Shown only: nothing can be ticked or changed here, and a complete checklist never makes a plan "
                  "executable; approval, policy and the live re-check still decide. An incident diagnosed before "
                  "everything here was done must be diagnosed again.")
MARKER_AT_DIAGNOSIS = ("no valid owner declaration: rerun safety needs the [triage] marker line in this task's log, "
                       "which is checked at each diagnosis")


def _item(key: str, label: str, who: str, done: bool, missing: str | None, detail: str = "",
          waiting: bool = False) -> dict[str, Any]:
    """One checklist row. ``missing`` is the healing setup request's text for it (None while it waits on an
    earlier item, which is then the one counted as missing)."""
    state = "done" if done else ("waiting" if waiting else "missing")
    return {"key": key, "label": label, "who": who, "state": state, "missing": None if done else missing,
            "detail": detail}


def healing_checklist(settings: Settings, reg: PipelineRegistration, halted: bool,
                      connection: Callable[[str], AirflowConnectionView]) -> list[dict[str, Any]]:
    """SPEC Part P: every item healing needs, in a fixed order, each done, missing or waiting on an earlier item,
    with who does it. Read-only: computing it changes nothing."""
    live = settings.healing_execution_mode.value == "LIVE"
    imported = reg.connection_id is not None
    items = [
        _item("server_live", "The server runs in LIVE", "operator", live,
              "the server runs in DRY_RUN: plans are only rehearsed (operator: HEALING_EXECUTION_MODE=LIVE)"),
        _item("healing_enabled", "Healing is on for the whole server", "operator", settings.healing_enabled,
              "healing is off for the whole server (operator: HEALING_ENABLED=true)"),
        _item("not_halted", "Healing is not halted", "HUMAN ADMIN", not halted, "healing is halted (HUMAN ADMIN)"),
        _item("imported", "Imported through Connect a platform", "ENGINEER or ADMIN (Connect a platform)", imported,
              "the pipeline was not imported through Connect a platform, so it has no write access"),
    ]
    if not imported:
        items.append(_item("write_access", "Write access saved" + (" and verified" if live else ""), "HUMAN ADMIN",
                           False, None, "waits until the pipeline is imported through Connect a platform",
                           waiting=True))
    else:
        try:
            view = connection(reg.connection_id)
        except Exception:  # noqa: BLE001 - shown as missing; reading it changes nothing
            items.append(_item("write_access", "Write access saved", "HUMAN ADMIN", False,
                               "its connection's write access cannot be read now"))
        else:
            if not view.write_configured:
                items.append(_item("write_access", "Write access saved", "HUMAN ADMIN", False,
                                   "no write access saved for its connection (HUMAN ADMIN: Connect a platform, "
                                   "Write access for healing)"))
            elif live and view.write_access != "verified":
                detail = f": {view.write_access_detail}" if view.write_access_detail else ""
                items.append(_item("write_access", "Write access saved and verified", "HUMAN ADMIN", False,
                                   f"write access not verified{detail} (HUMAN ADMIN: Test write access)"))
            else:
                items.append(_item("write_access", "Write access saved" + (" and verified" if live else ""),
                                   "HUMAN ADMIN", True, None))
    items += [
        _item("pipeline_switch", "The pipeline's healing switch is on", "HUMAN ADMIN", reg.healing_enabled,
              "the pipeline's healing switch is off (HUMAN ADMIN: Register Pipeline)"),
        _item("allowed_actions", "At least one allowed action", "HUMAN ADMIN", bool(reg.allowed_actions),
              "no allowed actions (HUMAN ADMIN: Register Pipeline)"),
        _item("approvers", "At least one approver listed", "HUMAN ADMIN", bool(reg.approver_ids),
              "no approvers listed (HUMAN ADMIN: Register Pipeline)"),
    ]
    return items


def missing_for_healing(settings: Settings, reg: PipelineRegistration, halted: bool,
                        connection: Callable[[str], AirflowConnectionView]) -> list[str]:
    """What is still missing before this pipeline's failures can be healed, in a fixed order: server mode and global
    switch, write access, the pipeline's healing switch, allowed actions, approvers. Empty when nothing is. These are
    exactly the missing items of the healing checklist (SPEC Part P, Q)."""
    return [item["missing"] for item in healing_checklist(settings, reg, halted, connection)
            if item["state"] == "missing"]


def task_checklist(reg: PipelineRegistration, declarations: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    """Per task: a valid owner idempotency declaration, or else the [triage] marker, checked only at each diagnosis.
    ``declarations`` maps task id to the Pipelines page's declaration view."""
    rows = []
    for task_id in sorted(reg.task_policies):
        view = declarations.get(task_id)
        if view is not None and view["valid"]:
            rows.append({"task_id": task_id, "state": "declared", "who": "ENGINEER",
                         "detail": f"owner declaration by {view['declared_by']}, valid until {view['expires_at'][:10]}"})
        else:
            reason = f" (a declaration exists but does not count: {view['reason']})" if view is not None else ""
            rows.append({"task_id": task_id, "state": "at_diagnosis", "who": "ENGINEER",
                         "detail": MARKER_AT_DIAGNOSIS + reason})
    return rows


class SetupRequestLimiter:
    """Both hourly limits of SPEC Part Q on the server's clock: one per principal per pipeline, and `per_pipeline`
    across all principals. A request is counted only when both allow it, so a refused one uses up nothing."""

    def __init__(self, per_pipeline: int, clock: Callable[[], datetime]) -> None:
        self._per_pipeline, self._clock = per_pipeline, clock
        self._by_principal: dict[tuple[str, str], deque[datetime]] = defaultdict(deque)
        self._by_pipeline: dict[str, deque[datetime]] = defaultdict(deque)
        self._lock = threading.Lock()

    def refusal(self, principal_id: str, pipeline_id: str) -> str | None:
        """None, and the request is counted; or why it is refused, and nothing is counted."""
        now = self._clock()
        with self._lock:
            mine, pipeline = self._by_principal[(principal_id, pipeline_id)], self._by_pipeline[pipeline_id]
            for hits in (mine, pipeline):
                while hits and now - hits[0] >= WINDOW:
                    hits.popleft()
            if len(mine) >= PER_PRINCIPAL:
                return "you already asked for healing on this pipeline in the last hour; try again later"
            if len(pipeline) >= self._per_pipeline:
                return (f"this pipeline already has {self._per_pipeline} healing setup request(s) in the last hour; "
                        "try again later")
            mine.append(now)
            pipeline.append(now)
            return None
