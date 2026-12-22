"""Automatic registration (SPEC Z11.1). On by default (AUTO_REGISTER_PIPELINES), every AUTO_REGISTER_MINUTES and
right after a connection is saved.

For each connection, the DAGs its read account can see (the same read-only listing as Connect, up to its cap) that
are not registered anywhere are registered with every task answer "Don't know", healing off, no allowed actions and
no approvers. Such a pipeline can be diagnosed and guided, never healed, until people answer and an admin sets
healing up. An existing registration is never changed, a DAG registered from another connection is skipped (SPEC
A8), and nothing is ever unregistered. Only GET is sent; no notice is sent; every registration is audited as SYSTEM.
"""

import threading
from typing import Any

from adapters.base.interfaces import AdapterError
from api.connections import DAG_LIST_CAP
from api.container import AppContainer
from core.logging_setup import get_logger
from core.models.enums import AuditEventType
from core.onboarding import UNKNOWN_ANSWERS, OnboardingError, registration_from_answers

_log = get_logger(__name__)
ACTOR = "SYSTEM"
REGISTERED_BY = "SYSTEM:auto-register"


class AutoRegistrar:
    def __init__(self, container: AppContainer, interval_minutes: int) -> None:
        self._c = container
        self._interval = interval_minutes * 60
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._pending: set[str] = set()
        self._pending_lock = threading.Lock()
        self._thread: threading.Thread | None = None

    def sweep_connection(self, connection_id: str) -> dict[str, Any]:
        """One read-only sweep of one connection. Returns the DAG ids registered and skipped, or a fixed-text error."""
        registered: list[str] = []
        elsewhere: list[str] = []
        try:
            runtime = self._c.connections.runtime(connection_id)
            summaries, _skipped, _truncated = runtime.adapter.list_dag_summaries(cap=DAG_LIST_CAP)
        except (AdapterError, ValueError, LookupError) as exc:
            _log.warning("auto_register_read_failed", extra={"connection_id": connection_id,
                                                              "error": type(exc).__name__})
            return {"connection_id": connection_id, "error": "Airflow could not be read"}
        except Exception as exc:  # noqa: BLE001 - an unusable connection (credentials, URL) never stops the others
            _log.warning("auto_register_connection_unavailable", extra={"connection_id": connection_id,
                                                                        "error": type(exc).__name__})
            return {"connection_id": connection_id, "error": "connection unavailable"}
        for dag in summaries:
            pipeline_id = dag["pipeline_id"]
            existing = self._c.repo.get_pipeline(pipeline_id)
            if existing is not None:
                if existing.connection_id != connection_id:
                    elsewhere.append(pipeline_id)
                continue
            try:
                task_ids = runtime.adapter.dag_task_ids(pipeline_id)
                reg = registration_from_answers(pipeline_id=pipeline_id, platform=runtime.view.platform,
                                                environment=runtime.view.environment, connection_id=connection_id,
                                                task_ids=task_ids, answers={t: UNKNOWN_ANSWERS for t in task_ids})
            except (AdapterError, OnboardingError, ValueError) as exc:
                _log.warning("auto_register_dag_skipped", extra={"connection_id": connection_id,
                                                                 "pipeline_id": pipeline_id,
                                                                 "error": type(exc).__name__})
                continue
            with self._c.lock:  # the manual import saves under the same lock: a person's answers are never overwritten
                if self._c.repo.get_pipeline(pipeline_id) is not None:
                    continue
                self._c.repo.save_pipeline(reg, REGISTERED_BY)
                self._c.audit.record(incident_id=f"pipeline:{pipeline_id}", actor=ACTOR,
                                     event_type=AuditEventType.PIPELINE_REGISTERED,
                                     payload={"healing_enabled": False, "connection_id": connection_id,
                                              "auto_registered": True, "unknown_answers": sorted(task_ids)})
            registered.append(pipeline_id)
        if registered:
            _log.info("auto_registered", extra={"connection_id": connection_id, "count": len(registered)})
        return {"connection_id": connection_id, "registered": registered, "registered_elsewhere": elsewhere}

    def sweep_once(self) -> list[dict[str, Any]]:
        return [self.sweep_connection(stored.view.connection_id) for stored in self._c.connections.repo.list()]

    def request(self, connection_id: str) -> None:
        """A connection was saved: sweep it now, in the background (the request does not wait for the listing)."""
        with self._pending_lock:
            self._pending.add(connection_id)
        self._wake.set()

    def _run(self) -> None:
        sweep_all = self._interval > 0  # at start, then every interval; a saved connection is swept on its own
        while not self._stop.is_set():
            with self._pending_lock:
                pending, self._pending = self._pending, set()
            try:
                if sweep_all:
                    self.sweep_once()
                else:
                    for connection_id in sorted(pending):
                        self.sweep_connection(connection_id)
            except Exception as exc:  # noqa: BLE001 - the sweeper must never take the API down
                _log.error("auto_register_failed", extra={"error": type(exc).__name__})
            woke = self._wake.wait(self._interval if self._interval > 0 else None)
            self._wake.clear()
            sweep_all = not woke and self._interval > 0

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="auto-register", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
