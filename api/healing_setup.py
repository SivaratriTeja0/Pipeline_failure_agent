"""SPEC Part Q: the healing setup request. What is still missing for healing is computed here, by the server, from
its own settings and the pipeline's registration at that moment; nothing in a request can add to or change it. The
request changes nothing: it only sends one notice and writes one audit event (api/routes.py)."""

import threading
from collections import defaultdict, deque
from collections.abc import Callable
from datetime import datetime, timedelta

from core.config import Settings
from core.models.guided import AirflowConnectionView
from core.models.pipeline import PipelineRegistration

WINDOW = timedelta(hours=1)
PER_PRINCIPAL = 1  # SPEC Part Q: one request per pipeline per principal per hour


def missing_for_healing(settings: Settings, reg: PipelineRegistration, halted: bool,
                        connection: Callable[[str], AirflowConnectionView]) -> list[str]:
    """What is still missing before this pipeline's failures can be healed, in a fixed order: server mode and global
    switch, write access, the pipeline's healing switch, allowed actions, approvers. Empty when nothing is."""
    live = settings.healing_execution_mode.value == "LIVE"
    missing = []
    if not live:
        missing.append("the server runs in DRY_RUN: plans are only rehearsed (operator: HEALING_EXECUTION_MODE=LIVE)")
    if not settings.healing_enabled:
        missing.append("healing is off for the whole server (operator: HEALING_ENABLED=true)")
    if halted:
        missing.append("healing is halted (HUMAN ADMIN)")
    if reg.connection_id is None:
        missing.append("the pipeline was not imported through Connect Airflow, so it has no write access")
    else:
        try:
            view = connection(reg.connection_id)
        except Exception:  # noqa: BLE001 - shown as missing; the request itself still changes nothing
            missing.append("its connection's write access cannot be read now")
        else:
            if not view.write_configured:
                missing.append("no write access saved for its connection (HUMAN ADMIN: Connect Airflow, "
                               "Write access for healing)")
            elif live and view.write_access != "verified":
                detail = f": {view.write_access_detail}" if view.write_access_detail else ""
                missing.append(f"write access not verified{detail} (HUMAN ADMIN: Test write access)")
    if not reg.healing_enabled:
        missing.append("the pipeline's healing switch is off (HUMAN ADMIN: Register Pipeline)")
    if not reg.allowed_actions:
        missing.append("no allowed actions (HUMAN ADMIN: Register Pipeline)")
    if not reg.approver_ids:
        missing.append("no approvers listed (HUMAN ADMIN: Register Pipeline)")
    return missing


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
