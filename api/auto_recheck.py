"""Optional automatic re-check of attested fixes (Phase 8, Y3). Off by default.

    RECHECK_AUTO_MINUTES=10        # sweep every 10 minutes (unset or 0 = off)
    RECHECK_AUTO_FOR_MINUTES=1440  # stop re-checking an incident this long after its last fix attestation

For every incident in AWAITING_FIX_CONFIRMATION whose last "I applied the fix" is within the window, the sweeper
runs the same read-only re-check an engineer runs with the Re-check button (actor SYSTEM). It only reads Airflow.
A confirmed fix leads to re-investigation, and any rerun plan that follows still needs its own human approval;
the sweeper never approves, executes or clears anything.
"""

import threading
from datetime import datetime, timedelta

from api.container import AppContainer
from core.logging_setup import get_logger
from core.models.enums import IncidentState

_log = get_logger(__name__)
DEFAULT_WINDOW_MINUTES = 24 * 60


def auto_recheck_settings(env: dict[str, str]) -> tuple[float, float] | None:
    """(interval minutes, window minutes), or None when the feature is off or misconfigured (fail closed: off)."""
    try:
        interval = float(env.get("RECHECK_AUTO_MINUTES") or 0)
        window = float(env.get("RECHECK_AUTO_FOR_MINUTES") or DEFAULT_WINDOW_MINUTES)
    except ValueError:
        _log.warning("auto_recheck_disabled", extra={"detail": "RECHECK_AUTO_MINUTES / _FOR_MINUTES must be numbers"})
        return None
    if not interval > 0 or not window > 0:
        return None
    return interval, window


class AutoRechecker:
    def __init__(self, container: AppContainer, interval_minutes: float, window_minutes: float) -> None:
        self._c = container
        self._interval = interval_minutes * 60
        self._window = timedelta(minutes=window_minutes)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def _attested_at(self, attestations) -> datetime | None:
        stamps = [a.timestamp for a in attestations if a.timestamp is not None]
        return max(stamps) if stamps else None

    def sweep_once(self) -> list[dict[str, str]]:
        """One pass. Returns what happened to each incident it looked at."""
        outcomes: list[dict[str, str]] = []
        now = self._c.clock()
        for incident in self._c.store.list_incidents():
            if incident.state is not IncidentState.AWAITING_FIX_CONFIRMATION:
                continue
            attested = self._attested_at(incident.attestations)
            if attested is None or now - attested > self._window:
                outcomes.append({"incident_id": incident.incident_id, "skipped": "outside the auto re-check window"})
                continue
            try:
                with self._c.lock:
                    outcome = self._c.orchestrator_for_incident(incident.incident_id).auto_recheck(incident.incident_id)
            except Exception as exc:  # one unreadable incident must not stop the sweep
                _log.warning("auto_recheck_failed", extra={"incident_id": incident.incident_id,
                                                           "error": type(exc).__name__})
                outcomes.append({"incident_id": incident.incident_id, "error": type(exc).__name__})
                continue
            outcomes.append({"incident_id": incident.incident_id, "verdict": outcome.check.verdict.value,
                             "incident_state": outcome.incident_state.value})
        return outcomes

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            try:
                self.sweep_once()
            except Exception as exc:  # the sweeper must never take the API down
                _log.error("auto_recheck_sweep_failed", extra={"error": type(exc).__name__})

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="auto-recheck", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)


class WaitRechecker:
    """SPEC Z4.1: every WAIT_RECHECK_MINUTES, the read-only re-check of each incident waiting for its cause to clear
    (actor SYSTEM). It only reads the platform. A cleared cause leads to re-investigation, whose plan still needs a
    person's approval; the end of the WAIT_RECHECK_FOR_HOURS window hands the incident to a person. It never approves,
    executes or clears anything."""

    def __init__(self, container: AppContainer, interval_minutes: float) -> None:
        self._c = container
        self._interval = interval_minutes * 60
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def sweep_once(self) -> list[dict[str, str]]:
        outcomes: list[dict[str, str]] = []
        for incident in self._c.store.list_incidents():
            if incident.state is not IncidentState.AWAITING_CAUSE_CLEARED:
                continue
            try:
                with self._c.lock:
                    outcome = self._c.orchestrator_for_incident(incident.incident_id).auto_cause_recheck(
                        incident.incident_id)
            except Exception as exc:  # one unreadable incident must not stop the sweep
                _log.warning("wait_recheck_failed", extra={"incident_id": incident.incident_id,
                                                           "error": type(exc).__name__})
                outcomes.append({"incident_id": incident.incident_id, "error": type(exc).__name__})
                continue
            outcomes.append({"incident_id": incident.incident_id, "verdict": outcome.check.verdict.value,
                             "incident_state": outcome.incident_state.value})
        return outcomes

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            try:
                self.sweep_once()
            except Exception as exc:  # the sweeper must never take the API down
                _log.error("wait_recheck_sweep_failed", extra={"error": type(exc).__name__})

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="wait-recheck", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
