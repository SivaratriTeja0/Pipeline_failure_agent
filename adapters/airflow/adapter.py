"""AirflowAdapter: read-only investigation adapter built on AirflowReadClient (GET only).

Execution identity: ``pipeline_id`` = dag_id, ``execution_id`` = ``platform_run_id`` = dag_run_id.
Airflow-specific identifiers (try_number, map_index, logical_date) live in event metadata.

Capability mapping (honest; Airflow's REST API exposes orchestration metadata only):
  run_logs            task logs                      -> get_run_output
  run_history         DAG run / task instance history -> get_run_history, get_task_state,
                                                         get_pipeline_state
  configuration       DAG details + task definition   -> get_configuration
  upstream_status     upstream task states in the run -> get_upstream_status
  downstream_status   downstream task states          -> get_downstream_status
Schema, row counts, data quality, lineage, state tracking, transactions, code changes,
infrastructure events and permissions are not available from Airflow and are UNAVAILABLE.
"""

from collections.abc import Callable
from datetime import datetime
from typing import Any

from adapters.airflow.client import AirflowNotFoundError, AirflowReadClient
from adapters.airflow.schemas import AirflowTask, AirflowTaskInstance
from adapters.base.evidence import DEMO_LABEL, build_evidence
from adapters.base.interfaces import AdapterError, PipelineAdapter
from core.canonical import canonical_hash
from core.evidence.conventions import (
    BASIS_DIRECT,
    BASIS_INFERRED,
    CAUSE_CLEARED_BASIS,
    CAUSE_CLEARED_CANDIDATE,
    CAUSE_CLEARED_FOR,
    CONCURRENCY,
    DECLARED_DEPENDENCY,
    DURATION_READING,
    LATER_TASK_RUNS,
    MANUAL_FIX_CATEGORIES,
    OBSERVED_TASK_STATES,
    SAME_TASK_LATER,
    SHARED_RESOURCE,
    TRIAGE_MARKERS,
    parse_marker_values,
)
from core.evidence.dag_code import (
    DAG_CODE,
    DagCode,
    DagCodeInfo,
    DagCodeStatus,
    LineMatch,
    build_excerpt,
    locate,
    parse_tracebacks,
)
from core.evidence.duration import read_duration
from core.evidence.log_extraction import extract_log_excerpt
from core.evidence.upstream import UPSTREAM_RUNS_READ, same_date_run
from core.evidence.normalizer import normalize
from core.models.base import PIPELINE_ID_RE, RUN_ID_RE, TASK_ID_RE, utcnow
from core.models.enums import ContentKind, EvidenceCategory, ReadCapability, Reliability, TemporalLabel
from core.models.events import PipelineFailureEvent
from core.models.evidence import EvidenceItem
from core.models.pipeline import DeclaredDependency
from core.models.reads import ReadRequest, ReadResult, ReadStatus
from core.remediation.fix_confirmation import RunDates, compare_run_dates
from core.remediation.selector import RunSnapshot, TaskInstanceSnapshot

RC = ReadCapability
AIRFLOW_READ_CAPABILITIES = frozenset(
    {RC.RUN_LOGS, RC.RUN_HISTORY, RC.CONFIGURATION, RC.UPSTREAM_STATUS, RC.DOWNSTREAM_STATUS}
)
_MAX_LOGS_PER_READ = 3
_MAX_LATER_FAILURE_LOGS = 2
# At most this many later runs of the failed task are read (SPEC L1/L10). The same bound covers the date check of
# their successes, and it is the number the INFERRED condition states.
_LATER_TASK_READ_LIMIT = 25
_FAILED = ("failed",)
# Phase 2.5: the failed attempt's duration is compared with the task in at most this many recent successful runs.
_DURATION_RUNS = 7


def _parse_dt(value: Any) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _seconds(ti: AirflowTaskInstance) -> float | None:
    """The instance's run time: Airflow's own duration, else end minus start; None when neither is readable."""
    if ti.duration is not None:
        return float(ti.duration)
    if ti.start_date is not None and ti.end_date is not None:
        return (ti.end_date - ti.start_date).total_seconds()
    return None


def _ti_summary(ti: AirflowTaskInstance) -> dict[str, Any]:
    return {
        "dag_id": ti.dag_id,
        "dag_run_id": ti.dag_run_id,
        "task_id": ti.task_id,
        "map_index": ti.map_index,
        "state": ti.state,
        "try_number": ti.try_number,
        "start_date": ti.start_date.isoformat() if ti.start_date else None,
        "end_date": ti.end_date.isoformat() if ti.end_date else None,
        "pool": ti.pool,
        "queue": ti.queue,
        "hostname": ti.hostname,
        "operator": ti.operator,
    }


def _no_dag_file(reason: str) -> DagCode:
    """No excerpt, because the DAG's file location could not be learned (SPEC Part H: UNAVAILABLE, never guessed)."""
    return DagCode(info=DagCodeInfo(status=DagCodeStatus.UNAVAILABLE, dag_file="the DAG file", reason=reason,
                                    label=f"No excerpt: {reason}."))


def failures_after(failures: list[AirflowTaskInstance], successes: list[AirflowTaskInstance]) -> bool:
    """True when the newest later instance failed (the most recent evidence says it is still broken)."""
    newest_fail = max((ti.end_date for ti in failures if ti.end_date), default=None)
    newest_ok = max((ti.end_date for ti in successes if ti.end_date), default=None)
    return newest_fail is not None and (newest_ok is None or newest_fail > newest_ok)


def _operators(tasks: list[AirflowTask]) -> dict[str, str | None]:
    """Task id -> operator class name, for tasks whose id passes the pattern. A missing or odd name is None."""
    out: dict[str, str | None] = {}
    for task in tasks:
        if not TASK_ID_RE.match(task.task_id):
            continue
        name = (task.class_ref or {}).get("class_name")
        out[task.task_id] = name if isinstance(name, str) and name.isidentifier() and len(name) <= 200 else None
    return out


class AirflowAdapter(PipelineAdapter):
    platform = "airflow"

    def __init__(
        self,
        client: AirflowReadClient,
        *,
        demo: bool = False,
        max_log_bytes: int = 50_000,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self._client = client
        self.demo = demo
        self._max_log_bytes = max_log_bytes
        self._clock = clock

    # ------------------------------------------------------------------ basics

    @property
    def is_demo(self) -> bool:
        return self.demo or self._client.fake_airflow_detected

    @property
    def read_client(self) -> AirflowReadClient:
        """The GET-only client (used for connection tests: health and version)."""
        return self._client

    @property
    def _demo_label(self) -> str | None:
        return DEMO_LABEL if self.is_demo else None

    def read_capabilities(self) -> frozenset[ReadCapability]:
        return AIRFLOW_READ_CAPABILITIES

    def normalize_failure(self, payload: dict[str, Any]) -> PipelineFailureEvent:
        dag_id = payload.get("dag_id")
        run_id = payload.get("dag_run_id") or payload.get("run_id")
        task_id = payload.get("task_id")
        if not isinstance(dag_id, str) or not PIPELINE_ID_RE.match(dag_id):
            raise ValueError("payload has no valid dag_id")
        if not isinstance(run_id, str) or not RUN_ID_RE.match(run_id):
            raise ValueError("payload has no valid dag_run_id")
        if task_id is not None and (not isinstance(task_id, str) or not TASK_ID_RE.match(task_id)):
            raise ValueError("payload has an invalid task_id")
        try_number = payload.get("try_number")
        map_index = payload.get("map_index", -1)
        return PipelineFailureEvent(
            event_id="evt-" + canonical_hash(["airflow", dag_id, run_id, task_id, try_number, map_index])[:16],
            platform="airflow",
            orchestrator="airflow",
            pipeline_id=dag_id,
            pipeline_name=payload.get("dag_display_name") or dag_id,
            task_id=task_id,
            task_name=task_id,
            execution_id=run_id,
            platform_run_id=run_id,
            attempt_number=int(try_number) if try_number is not None else None,
            status=str(payload.get("state") or "failed"),
            failure_time=_parse_dt(payload.get("end_date")),
            start_time=_parse_dt(payload.get("start_date")),
            end_time=_parse_dt(payload.get("end_date")),
            error_message=payload.get("exception"),
            log_reference=payload.get("log_url"),
            environment=payload.get("environment"),
            metadata={
                "try_number": try_number,
                "map_index": map_index,
                "logical_date": payload.get("logical_date"),
                "demo": self._demo_label is not None,
            },
        )

    def _ev(self, req: ReadRequest, *, capability: RC, tool: str, source: str, **kw: Any) -> EvidenceItem:
        return build_evidence(
            adapter="airflow",
            platform="airflow",
            capability=capability.value,
            tool=tool,
            source=source,
            req=req,
            collected_at=self._clock(),
            demo_label=self._demo_label,
            **kw,
        )

    def _guard(self, tool: str, fn: Callable[[], list[EvidenceItem]]) -> ReadResult:
        try:
            return ReadResult(tool=tool, status=ReadStatus.AVAILABLE, evidence=fn())
        except (AdapterError, ValueError) as exc:
            return ReadResult.error(tool, f"{type(exc).__name__}: {exc}")

    # ------------------------------------------------------------------ run snapshot (selector input)

    def task_graph(self, pipeline_id: str) -> dict[str, list[str]] | None:
        """Each task's direct upstream task ids, from the DAG's own graph (GET tasks). None if unreadable."""
        try:
            tasks = self._client.get_tasks(pipeline_id)
        except AdapterError:
            return None
        graph: dict[str, list[str]] = {t.task_id: [] for t in tasks}
        for t in tasks:
            for child in t.downstream_task_ids:
                graph.setdefault(child, []).append(t.task_id)
        return {task: sorted(parents) for task, parents in graph.items()}

    def get_run_snapshot(self, pipeline_id: str, execution_id: str) -> RunSnapshot:
        """Raises AdapterError if anything cannot be read; callers must treat that as unreadable."""
        run = self._client.get_dag_run(pipeline_id, execution_id)
        tasks = self._client.get_tasks(pipeline_id)
        tis = self._client.list_task_instances(pipeline_id, execution_id)
        upstream: dict[str, list[str]] = {t.task_id: [] for t in tasks}
        for t in tasks:
            for child in t.downstream_task_ids:
                upstream.setdefault(child, []).append(t.task_id)
        return RunSnapshot(
            dag_id=pipeline_id,
            dag_run_id=execution_id,
            run_state=run.state,
            task_instances=[
                TaskInstanceSnapshot(
                    task_id=ti.task_id,
                    map_index=None if ti.map_index < 0 else ti.map_index,
                    try_number=ti.try_number,
                    state=ti.state if ti.state is not None else "none",
                    upstream_task_ids=sorted(upstream.get(ti.task_id, [])),
                    start_date=ti.start_date,
                    end_date=ti.end_date,
                )
                for ti in tis
            ],
        )

    def next_scheduled_run(self, pipeline_id: str) -> datetime | None:
        try:
            dag = self._client.get_dag(pipeline_id)
        except (AdapterError, ValueError):
            return None
        if dag.is_paused:
            return None  # a paused DAG will not run on its own
        return dag.next_dagrun_run_after or dag.next_dagrun_create_after

    def is_paused(self, pipeline_id: str) -> bool | None:
        try:
            return bool(self._client.get_dag(pipeline_id).is_paused)
        except (AdapterError, ValueError):
            return None

    def recent_failures(self, pipeline_id: str, limit: int = 5) -> list[dict[str, Any]]:
        """Failed task instances of recently failed DAG runs (GET only). Raises AdapterError."""
        payloads: list[dict[str, Any]] = []
        for run in self._client.list_dag_runs(pipeline_id, limit=limit, state=["failed"]):
            for ti in self._client.list_task_instances(pipeline_id, run.dag_run_id, state=["failed"]):
                payloads.append({
                    "dag_id": pipeline_id, "dag_run_id": run.dag_run_id, "task_id": ti.task_id,
                    "try_number": ti.try_number, "map_index": ti.map_index, "state": "failed",
                    "start_date": ti.start_date.isoformat() if ti.start_date else None,
                    "end_date": ti.end_date.isoformat() if ti.end_date else None,
                    "logical_date": run.logical_date.isoformat() if run.logical_date else None,
                    "source": "poller"})
        return payloads

    def failure_payload(self, pipeline_id: str, execution_id: str, task_id: str) -> dict[str, Any]:
        """The Diagnose button: a failure payload built from Airflow's own records (GET only)."""
        run = self._client.get_dag_run(pipeline_id, execution_id)
        tis = [ti for ti in self._client.list_task_instances(pipeline_id, execution_id) if ti.task_id == task_id]
        failed = [ti for ti in tis if ti.state == "failed"]
        if not failed:
            states = sorted({str(ti.state) for ti in tis}) or ["not found"]
            raise AdapterError(f"task {task_id} in run {execution_id} is not failed (state {', '.join(states)})")
        ti = failed[0]
        return {"dag_id": pipeline_id, "dag_run_id": execution_id, "task_id": task_id,
                "try_number": ti.try_number, "map_index": ti.map_index, "state": "failed",
                "start_date": ti.start_date.isoformat() if ti.start_date else None,
                "end_date": ti.end_date.isoformat() if ti.end_date else None,
                "logical_date": run.logical_date.isoformat() if run.logical_date else None,
                "source": "diagnose"}

    def list_dag_summaries(self, cap: int = 1000) -> tuple[list[dict[str, Any]], int, bool]:
        """The active DAGs visible to the read credentials, without their tasks, read in pages of 100 (GET only):
        (DAGs whose id passes the pattern, how many of the first ``cap`` failed it, whether Airflow has more than
        ``cap``). Raises AdapterError."""
        out: list[dict[str, Any]] = []
        skipped, offset, total = 0, 0, None
        while offset < cap and (total is None or offset < total):
            batch = self._client.list_dags(limit=min(100, cap - offset), offset=offset)
            total = batch.total_entries
            if not batch.dags:
                break
            for dag in batch.dags:
                if PIPELINE_ID_RE.match(dag.dag_id):
                    out.append({"pipeline_id": dag.dag_id, "is_paused": dag.is_paused, "owners": dag.owners,
                                "has_import_errors": dag.has_import_errors})
                else:
                    skipped += 1
            offset += len(batch.dags)
        return out, skipped, (total or 0) > cap

    def dag_task_ids(self, dag_id: str) -> list[str]:
        """One DAG's task ids whose id passes the pattern (GET only). Raises AdapterError."""
        return [t.task_id for t in self._client.get_tasks(dag_id) if TASK_ID_RE.match(t.task_id)]

    def task_operators(self, pipeline_id: str) -> dict[str, str | None]:
        """Each task's operator class name (class_ref.class_name) from one GET of the DAG's tasks, for suggested
        onboarding answers only (SPEC Z11.3). A missing or odd name is None. Raises AdapterError."""
        return _operators(self._client.get_tasks(pipeline_id))

    def failed_tasks_since(self, since: datetime) -> list[dict[str, Any]] | None:
        """SPEC Z11.2: one paginated GET of failed task instances across all DAGs (the documented ~ wildcard)."""
        out = []
        for ti in self._client.list_failed_task_instances_since(since):
            if PIPELINE_ID_RE.match(ti.dag_id) and RUN_ID_RE.match(ti.dag_run_id) and TASK_ID_RE.match(ti.task_id):
                out.append({"pipeline_id": ti.dag_id, "execution_id": ti.dag_run_id, "task_id": ti.task_id,
                            "try_number": ti.try_number, "map_index": ti.map_index,
                            "start_date": ti.start_date.isoformat() if ti.start_date else None,
                            "end_date": ti.end_date.isoformat() if ti.end_date else None})
        return out

    def run_failure_payloads(self, pipeline_id: str, execution_id: str,
                             tasks: list[dict[str, Any]]) -> list[dict[str, Any]] | None:
        """One GET of the run; the poller's payloads when the run has failed, None while it has not."""
        run = self._client.get_dag_run(pipeline_id, execution_id)
        if run.state != "failed":
            return None
        return [{"dag_id": pipeline_id, "dag_run_id": execution_id, "task_id": t["task_id"],
                 "try_number": t["try_number"], "map_index": t["map_index"], "state": "failed",
                 "start_date": t.get("start_date"), "end_date": t.get("end_date"),
                 "logical_date": run.logical_date.isoformat() if run.logical_date else None, "source": "poller"}
                for t in tasks]

    def pipeline(self, dag_id: str) -> dict[str, Any] | None:
        """One DAG with its task ids, or None when the read credentials cannot see it (GET only). Raises
        AdapterError for any other failure."""
        if not PIPELINE_ID_RE.match(dag_id):
            return None
        try:
            dag = self._client.get_dag(dag_id)
        except AirflowNotFoundError:
            return None
        operators = _operators(self._client.get_tasks(dag.dag_id))  # one GET: task ids and operator names
        return {"pipeline_id": dag.dag_id, "is_paused": dag.is_paused, "owners": dag.owners,
                "has_import_errors": dag.has_import_errors, "task_ids": list(operators),
                "task_operators": operators}

    def _later_runs_of_task(self, req: ReadRequest, failed_ti: AirflowTaskInstance
                            ) -> tuple[EvidenceItem | None, dict[str, Any] | None]:
        """Instances of the same task in other runs that started after the failure (e.g. a test run the
        engineer triggered after fixing the cause, or the next scheduled run). A later success is fresh
        evidence that a manual fix worked; a later failure with the same error says it did not.

        Also returns what was read about the failed task itself (``same_task_later``), so an INFERRED condition
        can state it truthfully; None when nothing was checked."""
        if failed_ti.end_date is None or req.task_id is None:
            return None, None
        later = [ti for ti in self._client.list_task_runs_since(req.pipeline_id, req.task_id, failed_ti.end_date,
                                                                limit=_LATER_TASK_READ_LIMIT)
                 if ti.dag_run_id != req.execution_id]
        finished = [ti for ti in later if ti.state == "success" and ti.end_date and ti.end_date > failed_ti.end_date]
        checked = {"task_id": req.task_id, "read": len(later), "read_limit": _LATER_TASK_READ_LIMIT,
                   "later_successes": sorted({ti.dag_run_id for ti in finished})}
        if not later:
            return None, checked
        # SPEC L10: a later success counts only if its run's date is on or after the failed run's, compared like
        # with like. The run of each later success read above (at most _LATER_TASK_READ_LIMIT) is read once (GET);
        # a run that cannot be read has an unreadable date.
        failed_run = self._run_dates(req.pipeline_id, req.execution_id)
        newest = sorted(finished, key=lambda ti: ti.end_date or failed_ti.end_date, reverse=True)
        runs = {ti.dag_run_id: self._run_dates(req.pipeline_id, ti.dag_run_id) for ti in newest}
        successes: list[AirflowTaskInstance] = []
        not_counted: list[dict[str, Any]] = []
        confirming: dict[str, Any] | None = None
        for ti in newest:
            comparison = compare_run_dates(failed_run, runs[ti.dag_run_id])
            run = runs[ti.dag_run_id]
            if comparison.counts and comparison.later_date is not None and comparison.failed_date is not None:
                successes.append(ti)
                confirming = confirming or {
                    "dag_run_id": ti.dag_run_id, "run_type": run.run_type if run else None,
                    "date_source": comparison.date_source, "date": comparison.later_date.isoformat(),
                    "failed_date": comparison.failed_date.isoformat()}
            else:
                not_counted.append({"dag_run_id": ti.dag_run_id, "run_type": run.run_type if run else None,
                                    "reason": comparison.reason})
        failures = sorted((ti for ti in later if ti.state == "failed"), key=lambda ti: ti.end_date or failed_ti.end_date,
                          reverse=True)
        failure_signals = []
        for ti in failures[:_MAX_LATER_FAILURE_LOGS]:
            try:
                log = self._client.get_task_log(req.pipeline_id, ti.dag_run_id, ti.task_id, ti.try_number, ti.map_index)
                signals = sorted({m.normalized_signal.value for m in normalize(log.text)})
            except AdapterError:
                signals = []
            failure_signals.append({"dag_run_id": ti.dag_run_id, "try_number": ti.try_number,
                                    "end_date": ti.end_date.isoformat() if ti.end_date else None, "signals": signals})
        newest_end = max((ti.end_date for ti in later if ti.end_date), default=None)
        item = self._ev(
            req, capability=RC.RUN_HISTORY, tool="get_run_history", key=f"later_runs:{req.task_id}",
            source=f"airflow:task_runs_since:{req.pipeline_id}:{req.task_id}", category=EvidenceCategory.RUN_HISTORY,
            description=(f"{len(successes)} later run(s) of task {req.task_id} succeeded with a date on or after the "
                         f"failed run's, {len(not_counted)} other later success(es) do not count, and {len(failures)} "
                         f"failed after the failure at {failed_ti.end_date.isoformat()}"),
            value={"later_successes": [_ti_summary(ti) for ti in successes], "not_counted": not_counted,
                   "later_failures": failure_signals},
            # SPEC L10: it confirms the fix in another interval, not the failed one, so it is capped at MEDIUM
            reliability=Reliability.MEDIUM, timestamp=newest_end,
            metadata={CAUSE_CLEARED_CANDIDATE: bool(successes) and not failures_after(failures, successes),
                      # DIRECT: the failed task itself ran again (SPEC L1/L10)
                      CAUSE_CLEARED_BASIS: BASIS_DIRECT,
                      # a later success of the same task speaks to causes a person fixes outside the system
                      CAUSE_CLEARED_FOR: sorted(MANUAL_FIX_CATEGORIES),
                      LATER_TASK_RUNS: {"successes": len(successes), "failures": failure_signals,
                                        "confirming_run": confirming, "not_counted": not_counted}})
        return item, checked

    def _run_dates(self, dag_id: str, dag_run_id: str) -> RunDates | None:
        try:
            run = self._client.get_dag_run(dag_id, dag_run_id)
        except (AdapterError, ValueError):
            return None
        return RunDates(dag_run_id=run.dag_run_id, run_type=run.run_type, logical_date=run.logical_date,
                        run_after=run.run_after)

    # ------------------------------------------------------------------ reads

    def _instances_for_task(self, req: ReadRequest) -> list[AirflowTaskInstance]:
        tis = self._client.list_task_instances(req.pipeline_id, req.execution_id)
        if req.task_id is not None:
            return [ti for ti in tis if ti.task_id == req.task_id]
        return [ti for ti in tis if ti.state in _FAILED]

    def get_run_output(self, req: ReadRequest) -> ReadResult:
        tool = "get_run_output"

        def run() -> list[EvidenceItem]:
            out: list[EvidenceItem] = []
            code_read = False
            targets = self._instances_for_task(req)[:_MAX_LOGS_PER_READ]
            for ti in targets:
                try_number = req.attempt_number if (req.attempt_number and req.task_id) else ti.try_number
                if try_number is None or try_number < 1:
                    continue
                log = self._client.get_task_log(req.pipeline_id, req.execution_id, ti.task_id, try_number,
                                                ti.map_index)
                excerpt = extract_log_excerpt(log.text, max_bytes=self._max_log_bytes,
                                              original_reference=f"{ti.task_id}[{ti.map_index}]/try{try_number}")
                key = f"{ti.task_id}:{ti.map_index}:{try_number}"
                source = f"airflow:task_log:{ti.task_id}:{ti.map_index}:try{try_number}"
                common = dict(capability=RC.RUN_LOGS, tool=tool, source=source, timestamp=ti.end_date,
                              attempt_number=try_number, metadata={"task_id": ti.task_id, "map_index": ti.map_index})
                # Rerun-safety markers come from the whole fetched log: the excerpt keeps only lines near
                # errors and may drop a later, more severe marker.
                log_common = {**common, "metadata": {**common["metadata"],
                                                     TRIAGE_MARKERS: parse_marker_values(log.text)}}
                out.append(self._ev(
                    req, category=EvidenceCategory.LOG, key=key,
                    description=f"Task log excerpt for {ti.task_id} (map_index {ti.map_index}), try {try_number}",
                    value={"excerpt": excerpt.excerpt, "matched_signatures": excerpt.matched_signatures,
                           "truncated": excerpt.truncated or log.truncated,
                           "original_bytes": log.original_bytes},
                    reliability=Reliability.HIGH, signal_text=excerpt.excerpt, **log_common))
                if excerpt.stack_trace:
                    out.append(self._ev(
                        req, category=EvidenceCategory.STACK_TRACE, key=key + ":trace",
                        description=f"Stack trace from {ti.task_id}, try {try_number}",
                        value=excerpt.stack_trace, reliability=Reliability.HIGH,
                        signal_text=excerpt.stack_trace, **common))
                if req.include_dag_code and not code_read and req.task_id == ti.task_id:
                    code_read = True  # one DAG file read per request, for the failed attempt only
                    code = self._dag_code_item(req, ti, try_number, log.text, key, source)
                    if code is not None:
                        out.append(code)
            return out

        return self._guard(tool, run)

    def _dag_code_item(self, req: ReadRequest, ti: AirflowTaskInstance, try_number: int, log_text: str, key: str,
                       log_source: str) -> EvidenceItem | None:
        """SPEC Part H: the failing line from the DAG file, from the full log of the failed attempt. One GET for the
        DAG's details (file location; v1 also file token and last-parsed time) and, only when a traceback frame is in
        the DAG's file, one GET for the file. Never raises: a failed read is an UNAVAILABLE item."""
        if not parse_tracebacks(log_text):
            return None
        major = 3 if self._client.api_version == "v2" else 2
        version = ti.dag_version.version_number if ti.dag_version is not None else None
        try:
            details = self._client.get_dag_details(req.pipeline_id)
        except (AdapterError, ValueError) as exc:
            code = _no_dag_file(f"the DAG's details could not be read ({type(exc).__name__})")
        else:
            loc = locate(log_text, details.fileloc) if details.fileloc else None
            if loc is None:
                code = _no_dag_file("Airflow did not report the DAG's file location")
            else:
                raw: bytes | None = None
                read_error: str | None = None
                if loc.frame is not None and (major == 2 or version is not None):
                    try:
                        raw = self._client.get_dag_source(req.pipeline_id, file_token=details.file_token,
                                                          version_number=version)
                    except (AdapterError, ValueError) as exc:
                        read_error = f"the DAG file could not be read ({type(exc).__name__})"
                code = build_excerpt(loc, raw, airflow_major=major, version_number=version,
                                     last_parsed_at=details.last_parsed_time, read_error=read_error)
        info = code.info
        # SPEC Part H: a differing or uncompared Airflow 2 line, and every Airflow 3 excerpt (its stored source can be
        # replaced without a new version), never influence confidence.
        mismatched = info.match in (LineMatch.DIFFERS, LineMatch.NOT_COMPARED, LineMatch.STORED_VERSION)
        where = f"line {info.line} of {info.dag_file}" if info.line else info.dag_file
        return self._ev(
            req, category=EvidenceCategory.STACK_TRACE, key=key + ":dag_code", capability=RC.RUN_LOGS,
            tool="get_run_output", source=f"airflow:dag_source:{req.pipeline_id}", timestamp=ti.end_date,
            attempt_number=try_number, description=f"Failing line from the DAG file: {where} ({info.status.value})",
            value=code.text, reliability=Reliability.MEDIUM, content_kind=ContentKind.DAG_CODE_EXCERPT,
            temporal_label=TemporalLabel.MISMATCHED if mismatched else TemporalLabel.CURRENT,
            metadata={"task_id": ti.task_id, "map_index": ti.map_index, "log_source": log_source,
                      DAG_CODE: info.model_dump(mode="json")})

    def get_run_history(self, req: ReadRequest) -> ReadResult:
        tool = "get_run_history"

        def run() -> list[EvidenceItem]:
            out: list[EvidenceItem] = []
            runs = self._client.list_dag_runs(req.pipeline_id, limit=req.limit + 1)
            others = [r for r in runs if r.dag_run_id != req.execution_id][: req.limit]
            out.append(self._ev(
                req, capability=RC.RUN_HISTORY, tool=tool, key="dag_runs",
                source=f"airflow:dag_runs:{req.pipeline_id}", category=EvidenceCategory.RUN_HISTORY,
                description=f"{len(others)} most recent other runs of {req.pipeline_id}",
                value=[{"dag_run_id": r.dag_run_id, "state": r.state, "run_type": r.run_type,
                        "start_date": r.start_date.isoformat() if r.start_date else None,
                        "end_date": r.end_date.isoformat() if r.end_date else None} for r in others],
                reliability=Reliability.MEDIUM,
                timestamp=self._clock()))  # a current read of the history; run dates are in the value

            active = [r for r in self._client.list_dag_runs(req.pipeline_id, limit=25, state=["running", "queued"])
                      if r.dag_run_id != req.execution_id]
            out.append(self._ev(
                req, capability=RC.RUN_HISTORY, tool=tool, key="active_runs",
                source=f"airflow:dag_runs:{req.pipeline_id}:active", category=EvidenceCategory.RUN_HISTORY,
                description=f"{len(active)} other active (running/queued) run(s) of {req.pipeline_id}",
                value=[{"dag_run_id": r.dag_run_id, "state": r.state} for r in active],
                reliability=Reliability.HIGH, timestamp=self._clock(),
                metadata={CONCURRENCY: "OVERLAP_CONFIRMED" if active else "NONE_CONFIRMED"}))

            if req.task_id is None:
                return out
            current = self._instances_for_task(req)
            if not current:
                return out
            failed_ti = current[0]
            overlapping = [r for r in runs if r.dag_run_id != req.execution_id and failed_ti.start_date
                           and failed_ti.end_date and r.start_date and r.start_date < failed_ti.end_date
                           and (r.end_date is None or r.end_date > failed_ti.start_date)]
            if overlapping:
                finished = [r for r in overlapping if r.state in ("success", "failed") and r.end_date
                            and r.end_date > failed_ti.end_date]
                all_done = len(finished) == len(overlapping)
                out.append(self._ev(
                    req, capability=RC.RUN_HISTORY, tool=tool, key="overlapping_runs",
                    source=f"airflow:dag_runs:{req.pipeline_id}:overlapping", category=EvidenceCategory.RUN_HISTORY,
                    description=(f"{len(overlapping)} other run(s) of {req.pipeline_id} overlapped the failed task; "
                                 f"{len(finished)} have since reached a terminal state"),
                    value=[{"dag_run_id": r.dag_run_id, "state": r.state,
                            "start_date": r.start_date.isoformat() if r.start_date else None,
                            "end_date": r.end_date.isoformat() if r.end_date else None} for r in overlapping],
                    reliability=Reliability.HIGH,
                    timestamp=max((r.end_date for r in finished if r.end_date), default=None) if all_done else None,
                    # DIRECT: it observes the overlapping runs themselves reaching a terminal state
                    metadata={CAUSE_CLEARED_CANDIDATE: all_done, CAUSE_CLEARED_BASIS: BASIS_DIRECT,
                              CAUSE_CLEARED_FOR: ["CONCURRENCY"]}))
            later_runs, same_task_checked = self._later_runs_of_task(req, failed_ti)
            if later_runs is not None:
                out.append(later_runs)
            if failed_ti.pool and failed_ti.end_date:
                later = self._client.list_pool_task_instances(
                    failed_ti.pool, state=["success"], start_date_gte=failed_ti.end_date, limit=req.limit)
                later = [ti for ti in later if not (ti.dag_run_id == req.execution_id and ti.task_id == req.task_id)]
                out.append(self._ev(
                    req, capability=RC.RUN_HISTORY, tool=tool, key=f"pool:{failed_ti.pool}",
                    source=f"airflow:pool_task_instances:{failed_ti.pool}", category=EvidenceCategory.RUN_HISTORY,
                    description=(f"{len(later)} task instance(s) in pool '{failed_ti.pool}' succeeded after the "
                                 f"failure at {failed_ti.end_date.isoformat()}"),
                    value={"pool": failed_ti.pool, "failure_end": failed_ti.end_date.isoformat(),
                           "later_successes": [_ti_summary(ti) for ti in later]},
                    # SPEC L1: other tasks sharing the pool only let us infer the cause cleared, so the item is
                    # INFERRED and capped at MEDIUM, however many later successes there are.
                    reliability=Reliability.MEDIUM,
                    timestamp=max((ti.end_date for ti in later if ti.end_date), default=None),
                    metadata={CAUSE_CLEARED_CANDIDATE: bool(later), CAUSE_CLEARED_BASIS: BASIS_INFERRED,
                              SHARED_RESOURCE: f"pool '{failed_ti.pool}'",
                              # what was read about the failed task itself, so the condition states only that
                              **({SAME_TASK_LATER: same_task_checked} if same_task_checked is not None else {}),
                              # later successes on a shared pool speak to transient infra causes only
                              CAUSE_CLEARED_FOR: ["NETWORK_CONNECTIVITY", "INFRASTRUCTURE", "RESOURCE_QUOTA"]}))
            return out

        return self._guard(tool, run)

    def get_task_state(self, req: ReadRequest) -> ReadResult:
        tool = "get_task_state"
        if req.task_id is None:
            return ReadResult.error(tool, "task_id is required")

        def run() -> list[EvidenceItem]:
            tis = self._instances_for_task(req)
            out = [self._ev(
                req, capability=RC.RUN_HISTORY, tool=tool, key=f"ti:{req.task_id}",
                source=f"airflow:task_instances:{req.task_id}", category=EvidenceCategory.STATE,
                description=f"Current state of task {req.task_id} in run {req.execution_id} (orchestrator state)",
                value=[_ti_summary(ti) for ti in tis], reliability=Reliability.HIGH,
                timestamp=self._clock(),
                metadata={"state_kind": "orchestrator_task_state",
                          OBSERVED_TASK_STATES: [{"task_id": ti.task_id, "map_index": ti.map_index,
                                                  "attempt": ti.try_number, "state": ti.state} for ti in tis]})]
            failed = [ti for ti in tis if ti.state == "failed"]
            if failed:
                out.append(self._duration_evidence(req, tool, failed[0]))
            return out

        return self._guard(tool, run)

    def _duration_evidence(self, req: ReadRequest, tool: str, failed_ti: AirflowTaskInstance) -> EvidenceItem:
        """Phase 2.5 (B-04): how long the failed attempt ran, against the same task in the DAG's most recent
        successful runs (at most _DURATION_RUNS, one GET each). A run where the task cannot be read is skipped."""
        recent: list[float] = []
        compared: list[str] = []
        for run in self._client.list_dag_runs(req.pipeline_id, limit=_DURATION_RUNS + 1, state=["success"]):
            if run.dag_run_id == req.execution_id or len(compared) >= _DURATION_RUNS or req.task_id is None:
                continue
            try:
                ti = self._client.get_task_instance(req.pipeline_id, run.dag_run_id, req.task_id)
            except (AdapterError, ValueError):
                continue
            seconds = _seconds(ti)
            if ti.state == "success" and seconds is not None:
                recent.append(seconds)
                compared.append(run.dag_run_id)
        result = read_duration(failed_seconds=_seconds(failed_ti), operator=failed_ti.operator, recent_seconds=recent)
        return self._ev(
            req, capability=RC.RUN_HISTORY, tool=tool, key=f"duration:{req.task_id}",
            source=f"airflow:task_instances:{req.task_id}:duration", category=EvidenceCategory.RUN_HISTORY,
            description=f"Duration of task {req.task_id} ({failed_ti.operator or 'operator unknown'}): {result.detail}",
            value={**result.model_dump(mode="json"), "operator": failed_ti.operator, "compared_run_ids": compared},
            reliability=Reliability.HIGH, timestamp=failed_ti.end_date, attempt_number=failed_ti.try_number,
            metadata={DURATION_READING: result.reading.value, "task_id": req.task_id})

    def get_pipeline_state(self, req: ReadRequest) -> ReadResult:
        tool = "get_pipeline_state"

        def run() -> list[EvidenceItem]:
            dag_run = self._client.get_dag_run(req.pipeline_id, req.execution_id)
            tis = self._client.list_task_instances(req.pipeline_id, req.execution_id)
            counts: dict[str, int] = {}
            for ti in tis:
                counts[ti.state or "none"] = counts.get(ti.state or "none", 0) + 1
            return [self._ev(
                req, capability=RC.RUN_HISTORY, tool=tool, key="dag_run",
                source=f"airflow:dag_run:{req.execution_id}", category=EvidenceCategory.STATE,
                description=f"DAG run {req.execution_id} state {dag_run.state}",
                value={"state": dag_run.state, "run_type": dag_run.run_type, "task_state_counts": counts,
                       "failed_tasks": sorted({ti.task_id for ti in tis if ti.state == "failed"})},
                reliability=Reliability.HIGH, timestamp=self._clock(),
                metadata={"state_kind": "orchestrator_run_state"})]

        return self._guard(tool, run)

    def get_configuration(self, req: ReadRequest) -> ReadResult:
        tool = "get_configuration"

        def run() -> list[EvidenceItem]:
            details = self._client.get_dag_details(req.pipeline_id)
            value: dict[str, Any] = {
                "dag": {"max_active_runs": details.max_active_runs, "max_active_tasks": details.max_active_tasks,
                        "catchup": details.catchup, "is_paused": details.is_paused,
                        "has_import_errors": details.has_import_errors,
                        "param_names": sorted((details.params or {}).keys())},
            }
            if req.task_id is not None:
                task = self._task(req.pipeline_id, req.task_id)
                value["task"] = {"retries": task.retries, "pool": task.pool, "queue": task.queue,
                                 "trigger_rule": task.trigger_rule, "depends_on_past": task.depends_on_past,
                                 "is_mapped": task.is_mapped, "execution_timeout": task.execution_timeout}
            return [self._ev(
                req, capability=RC.CONFIGURATION, tool=tool, key=f"config:{req.task_id}",
                source=f"airflow:dag_details:{req.pipeline_id}", category=EvidenceCategory.CONFIGURATION,
                description=f"DAG configuration for {req.pipeline_id} (param values withheld)",
                value=value, reliability=Reliability.HIGH, timestamp=self._clock())]

        return self._guard(tool, run)

    def _task(self, dag_id: str, task_id: str) -> AirflowTask:
        for task in self._client.get_tasks(dag_id):
            if task.task_id == task_id:
                return task
        raise AdapterError(f"task {task_id} not found in DAG {dag_id}")

    def _neighbour_status(self, req: ReadRequest, tool: str, upstream: bool) -> ReadResult:
        if req.task_id is None:
            return ReadResult.error(tool, "task_id is required")

        def run() -> list[EvidenceItem]:
            tasks = self._client.get_tasks(req.pipeline_id)
            if upstream:
                related = sorted(t.task_id for t in tasks if req.task_id in t.downstream_task_ids)
            else:
                related = sorted(self._task(req.pipeline_id, req.task_id).downstream_task_ids)
            tis = self._client.list_task_instances(req.pipeline_id, req.execution_id)
            states = [_ti_summary(ti) for ti in tis if ti.task_id in related]
            direction = "upstream" if upstream else "downstream"
            out = [self._ev(
                req, capability=RC.UPSTREAM_STATUS if upstream else RC.DOWNSTREAM_STATUS, tool=tool,
                key=f"{direction}:{req.task_id}", source=f"airflow:{direction}:{req.task_id}",
                category=EvidenceCategory.UPSTREAM if upstream else EvidenceCategory.DOWNSTREAM,
                description=f"{direction.capitalize()} tasks of {req.task_id} in run {req.execution_id}",
                value={"task_ids": related, "task_instances": states}, reliability=Reliability.HIGH,
                timestamp=self._clock())]
            if upstream:
                failed = next((ti for ti in tis if ti.task_id == req.task_id and ti.state == "failed"), None)
                out += self._graph_upstream_rerun(req, tool, failed, [ti for ti in tis if ti.task_id in related])
                out += [self._declared_upstream(req, tool, failed, dep) for dep in req.declared_upstream]
            return out

        return self._guard(tool, run)

    def _graph_upstream_rerun(self, req: ReadRequest, tool: str, failed: AirflowTaskInstance | None,
                              upstream_tis: list[AirflowTaskInstance]) -> list[EvidenceItem]:
        """Phase 2.6: an upstream task in the DAG's own graph (a declared dependency, SPEC L1) that succeeded in this
        same run after the failure, i.e. it was re-run since. DIRECT cause-cleared evidence for an upstream failure."""
        if failed is None or failed.end_date is None:
            return []
        out = []
        for ti in upstream_tis:
            if ti.state == "success" and ti.end_date is not None and ti.end_date > failed.end_date:
                out.append(self._ev(
                    req, capability=RC.UPSTREAM_STATUS, tool=tool, key=f"upstream-rerun:{ti.task_id}:{ti.map_index}",
                    source=f"airflow:upstream:{req.task_id}:{ti.task_id}", category=EvidenceCategory.UPSTREAM,
                    description=(f"Upstream task {ti.task_id} (in the DAG's own graph) succeeded in this run at "
                                 f"{ti.end_date.isoformat()}, after the failure at {failed.end_date.isoformat()}"),
                    value=_ti_summary(ti), reliability=Reliability.HIGH, timestamp=ti.end_date,
                    metadata={CAUSE_CLEARED_CANDIDATE: True, CAUSE_CLEARED_BASIS: BASIS_DIRECT,
                              CAUSE_CLEARED_FOR: ["UPSTREAM_DEPENDENCY"],
                              DECLARED_DEPENDENCY: {"dag_id": req.pipeline_id, "task_id": ti.task_id,
                                                    "declared_by": "dag_graph"}}))
        return out

    def _declared_upstream(self, req: ReadRequest, tool: str, failed: AirflowTaskInstance | None,
                           dep: DeclaredDependency) -> EvidenceItem:
        """Phase 2.6: a dependency declared at registration (SPEC L1). Its run for the same date as the failed run
        (like with like) is read, GET only; a success after the failure is DIRECT cause-cleared evidence."""
        name = f"{dep.dag_id}.{dep.task_id}" if dep.task_id else dep.dag_id
        kind = "task" if dep.task_id else "DAG"
        found: dict[str, Any] = {"dag_id": dep.dag_id, "task_id": dep.task_id, "declared_by": "registration"}
        candidate = False
        observed: datetime | None = None
        try:
            this_run = self._client.get_dag_run(req.pipeline_id, req.execution_id)
            runs = self._client.list_dag_runs(dep.dag_id, limit=UPSTREAM_RUNS_READ)
            match = same_date_run(
                RunDates(dag_run_id=this_run.dag_run_id, logical_date=this_run.logical_date,
                         run_after=this_run.run_after),
                [RunDates(dag_run_id=r.dag_run_id, run_type=r.run_type, logical_date=r.logical_date,
                          run_after=r.run_after) for r in runs])
            by_id = {r.dag_run_id: r for r in runs}
            if match.run is None:
                description = f"Declared upstream {kind} {name}: {match.reason}"
            else:
                states = []
                for dates in match.runs:
                    run = by_id[dates.dag_run_id]
                    if dep.task_id:
                        ti = self._client.get_task_instance(dep.dag_id, run.dag_run_id, dep.task_id)
                        state, end = ti.state, ti.end_date
                    else:
                        state, end = run.state, run.end_date
                    states.append({"dag_run_id": run.dag_run_id, "state": state,
                                   "end_date": end.isoformat() if end else None})
                    after = (failed is not None and failed.end_date is not None and end is not None
                             and end > failed.end_date)
                    if state == "success" and after and not candidate:
                        candidate, observed = True, end
                found.update(date_source=match.date_source, date=match.date, runs=states)
                first = states[0]
                when = f"{match.date_source} {match.date}"
                if candidate:
                    description = (f"Declared upstream {kind} {name} succeeded for the same {when} "
                                   f"(at {observed.isoformat() if observed else '?'}), after this failure")
                elif any(s["state"] == "success" for s in states):
                    description = (f"Declared upstream {kind} {name} succeeded for the same {when}, but not after "
                                   "this failure, so it does not show the cause has changed")
                else:
                    description = (f"Declared upstream {kind} {name}: for the same {when}, run "
                                   f"{first['dag_run_id']} is {first['state'] or 'in no state'}")
        except (AdapterError, ValueError) as exc:
            description = f"Declared upstream {kind} {name} could not be read: {type(exc).__name__}: {exc}"
            found["error"] = str(exc)[:300]
        metadata: dict[str, Any] = {DECLARED_DEPENDENCY: found, CAUSE_CLEARED_CANDIDATE: candidate}
        if candidate:
            metadata.update({CAUSE_CLEARED_BASIS: BASIS_DIRECT, CAUSE_CLEARED_FOR: ["UPSTREAM_DEPENDENCY"]})
        return self._ev(
            req, capability=RC.UPSTREAM_STATUS, tool=tool, key=f"declared-upstream:{name}",
            source=f"airflow:declared_upstream:{name}", category=EvidenceCategory.UPSTREAM,
            description=description, value=found, reliability=Reliability.HIGH,
            timestamp=observed if candidate else self._clock(), metadata=metadata)

    def get_upstream_status(self, req: ReadRequest) -> ReadResult:
        return self._neighbour_status(req, "get_upstream_status", upstream=True)

    def get_downstream_status(self, req: ReadRequest) -> ReadResult:
        return self._neighbour_status(req, "get_downstream_status", upstream=False)
