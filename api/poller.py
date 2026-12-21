"""Failure poller (spec Part N; on by default, SPEC Z11.2). POLLER_ENABLED, POLL_INTERVAL_SECONDS.

For each connection, one sweep sends one paginated GET listing failed task instances across every DAG that started
within POLL_LOOKBACK_HOURS (the documented ~ wildcard), keeps those of pipelines registered from that connection, and
reads each failed run not yet seen once (at most POLL_MAX_NEW_RUNS per connection per sweep). Only a run in the
failed state goes to intake; a run still running is read again in a later sweep. Pipelines registered without a
connection keep the per-pipeline read. Intake is the webhook's, and incident deduplication makes repeated sightings
a no-op. The poller only reads; it never acts, and one unreadable connection never stops the others.
"""

import threading
from collections import defaultdict
from datetime import timedelta
from typing import Any

from adapters.base.interfaces import AdapterError
from api.container import AppContainer
from core.incidents.dedup import DedupOutcome
from core.logging_setup import get_logger

_log = get_logger(__name__)
_SEEN_CAP = 50_000  # task instances remembered as handled; older entries are dropped (dedup still guards intake)


class FailurePoller:
    def __init__(self, container: AppContainer, interval: float = 60.0, limit: int = 5) -> None:
        self._c = container
        self._interval = interval
        self._limit = limit
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._seen: dict[tuple[str, str, str, int, int], None] = {}  # insertion-ordered, oldest first
        self.status: dict[str, dict[str, Any]] = {}  # per connection: the last sweep (counts, fixed-text reason)

    # ------------------------------------------------------------------ intake (shared)

    def _intake(self, orchestrator: Any, registration: Any, payload: dict[str, Any]) -> dict[str, Any] | None:
        adapter = orchestrator.adapter
        try:
            event = adapter.normalize_failure({**payload, "environment": registration.environment})
        except ValueError:
            return None
        with self._c.lock:
            decision = self._c.index.classify(event, self._c.clock())
            if decision.outcome is not DedupOutcome.NEW:
                self._c.index.link(decision, event)
                return {"event_id": event.event_id, "deduplicated": decision.outcome.value,
                        "incident_id": decision.incident_id}
            try:
                report = orchestrator.handle_failure(event, registration).report
            except Exception as exc:  # one bad failure must not end the sweep for every other pipeline
                _log.error("poll_triage_failed", extra={"pipeline_id": registration.pipeline_id,
                                                        "event_id": event.event_id, "error": type(exc).__name__})
                return {"event_id": event.event_id, "error": type(exc).__name__}
            symptoms = {s.claim_id.removeprefix("c-symptom-") for s in report.downstream_symptoms}
            self._c.index.register(report.incident_id, event, self._c.clock(), symptoms)
            return {"event_id": event.event_id, "incident_id": report.incident_id, "deduplicated": None}

    # ------------------------------------------------------------------ one connection, one cross-DAG read

    def _remember(self, key: tuple[str, str, str, int, int]) -> None:
        self._seen[key] = None
        while len(self._seen) > _SEEN_CAP:
            self._seen.pop(next(iter(self._seen)))

    def _sweep_connection(self, connection_id: str, registrations: dict[str, Any]) -> list[dict[str, Any]]:
        settings = self._c.settings
        status: dict[str, Any] = {"at": self._c.clock().isoformat(), "failed_tasks": 0, "runs_read": 0,
                                  "runs_waiting": 0, "incidents_opened": 0, "error": None}
        self.status[connection_id] = status
        outcomes: list[dict[str, Any]] = []
        try:
            orchestrator = self._c.connections.runtime(connection_id).orchestrator
            adapter = orchestrator.adapter
            found = adapter.failed_tasks_since(self._c.clock() - timedelta(hours=settings.poll_lookback_hours))
        except AdapterError as exc:
            _log.warning("poll_read_failed", extra={"connection_id": connection_id, "error": type(exc).__name__})
            status["error"] = "Airflow could not be read"
            return outcomes
        except Exception as exc:  # noqa: BLE001 - an unusable connection (credentials, URL) never stops the others
            _log.warning("poll_connection_unavailable", extra={"connection_id": connection_id,
                                                               "error": type(exc).__name__})
            status["error"] = "connection unavailable"
            return outcomes
        if found is None:  # the platform has no cross-pipeline read: per pipeline, as before
            for registration in registrations.values():
                outcomes.extend(self._sweep_pipeline(orchestrator, registration))
            return outcomes
        runs: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        for task in found:
            if task["pipeline_id"] not in registrations:
                continue
            key = (task["pipeline_id"], task["execution_id"], task["task_id"], int(task["try_number"]),
                   int(task["map_index"]))
            if key not in self._seen:
                runs[(task["pipeline_id"], task["execution_id"])].append(task)
        status["failed_tasks"] = sum(len(v) for v in runs.values())
        for n, ((pipeline_id, execution_id), tasks) in enumerate(sorted(runs.items())):
            if n >= settings.poll_max_new_runs:
                status["runs_waiting"] = len(runs) - n
                break
            try:
                payloads = adapter.run_failure_payloads(pipeline_id, execution_id, tasks)
            except AdapterError as exc:
                _log.warning("poll_run_read_failed", extra={"pipeline_id": pipeline_id, "error": type(exc).__name__})
                continue
            status["runs_read"] += 1
            if payloads is None:  # the run has not failed (yet): read again next sweep
                continue
            for task, payload in zip(tasks, payloads):
                outcome = self._intake(orchestrator, registrations[pipeline_id], payload)
                if outcome is None or "error" not in outcome:
                    self._remember((pipeline_id, execution_id, task["task_id"], int(task["try_number"]),
                                    int(task["map_index"])))
                if outcome is not None:
                    outcomes.append(outcome)
                    if outcome.get("incident_id") and outcome.get("deduplicated") is None:
                        status["incidents_opened"] += 1
        return outcomes

    # ------------------------------------------------------------------ pipelines without a connection

    def _sweep_pipeline(self, orchestrator: Any, registration: Any) -> list[dict[str, Any]]:
        try:
            failures = orchestrator.adapter.recent_failures(registration.pipeline_id, self._limit)
        except AdapterError as exc:
            _log.warning("poll_read_failed", extra={"pipeline_id": registration.pipeline_id, "error": str(exc)})
            return []
        return [o for o in (self._intake(orchestrator, registration, p) for p in failures) if o is not None]

    def poll_once(self) -> list[dict[str, Any]]:
        """One sweep. Returns what happened to each failure seen (new incident, deduplicated, or an error)."""
        outcomes: list[dict[str, Any]] = []
        by_connection: dict[str, dict[str, Any]] = defaultdict(dict)
        for registration in self._c.repo.list_pipelines():
            if registration.connection_id:
                by_connection[registration.connection_id][registration.pipeline_id] = registration
                continue
            try:
                orchestrator = self._c.orchestrator_for_registration(registration)
            except Exception as exc:  # an unusable configuration must not stop the sweep
                _log.warning("poll_connection_unavailable", extra={"pipeline_id": registration.pipeline_id,
                                                                   "error": type(exc).__name__})
                continue
            if orchestrator is not None:
                outcomes.extend(self._sweep_pipeline(orchestrator, registration))
        live = {s.view.connection_id for s in self._c.connections.repo.list()}  # a deleted connection is not swept
        for connection_id in sorted(by_connection):
            if connection_id in live:
                outcomes.extend(self._sweep_connection(connection_id, by_connection[connection_id]))
        return outcomes

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            try:
                self.poll_once()
            except Exception as exc:  # the poller must never take the API down
                _log.error("poll_failed", extra={"error": type(exc).__name__})

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="failure-poller", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
