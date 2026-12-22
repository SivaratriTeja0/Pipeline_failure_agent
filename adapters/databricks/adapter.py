"""DatabricksJobsAdapter: read-only investigation adapter for Databricks Jobs (SPEC Z3.3, Phase 3).

Execution identity: ``pipeline_id`` = the job id, ``execution_id`` = ``platform_run_id`` = the job run id, and a task
is its ``task_key``. A repair re-runs tasks inside the same job run, so the execution id never changes (IN_PLACE).
The task run's own id and attempt number go in event metadata; the agent's try number is ``attempt_number + 1``.

Capability mapping (honest; the Jobs API exposes orchestration metadata only):
  run_logs            task run output: error, error_trace, logs      -> get_run_output
  run_history         job runs, task runs, active and later runs      -> get_run_history, get_task_state,
                                                                          get_pipeline_state
  configuration       job settings and the task's definition kind     -> get_configuration
  upstream_status     depends_on tasks in the same run                -> get_upstream_status
  downstream_status   tasks that depend on the failed task            -> get_downstream_status
Schema, row counts, data quality, lineage, state tracking, transactions, code changes, infrastructure events and
permissions are not read and are UNAVAILABLE. No DAG-file excerpt exists for Databricks (Part H is Airflow's).

Dates (SPEC L10). A Databricks job run has no logical date or "due" time, only when it started, so a later run of the
failed task can never confirm a fix here: its date is unreadable, and the evidence says so.
"""

import re
from collections.abc import Callable
from datetime import datetime
from typing import Any

from adapters.base.evidence import DEMO_LABEL, build_evidence
from adapters.base.interfaces import AdapterError, PipelineAdapter
from adapters.databricks.client import DatabricksNotFoundError, DatabricksReadClient, numeric_id
from adapters.databricks.schemas import ACTIVE_STATES, Run, TaskRun, from_millis
from core.canonical import canonical_hash
from core.evidence.conventions import (
    BASIS_DIRECT,
    BASIS_INFERRED,
    CAUSE_CLEARED_BASIS,
    CAUSE_CLEARED_CANDIDATE,
    CAUSE_CLEARED_FOR,
    CONCURRENCY,
    DECLARED_DEPENDENCY,
    LATER_TASK_RUNS,
    MANUAL_FIX_CATEGORIES,
    OBSERVED_TASK_STATES,
    SAME_TASK_LATER,
    SHARED_RESOURCE,
    TRIAGE_MARKERS,
    parse_marker_values,
)
from core.evidence.log_extraction import extract_log_excerpt
from core.evidence.normalizer import normalize
from core.models.base import PIPELINE_ID_RE, RUN_ID_RE, TASK_ID_RE, utcnow
from core.models.enums import EvidenceCategory, ReadCapability, Reliability
from core.models.events import PipelineFailureEvent
from core.models.evidence import EvidenceItem
from core.models.reads import ReadRequest, ReadResult, ReadStatus
from core.remediation.fix_confirmation import RunDates, compare_run_dates
from core.remediation.selector import RunSnapshot, TaskInstanceSnapshot

RC = ReadCapability
DATABRICKS_READ_CAPABILITIES = frozenset(
    {RC.RUN_LOGS, RC.RUN_HISTORY, RC.CONFIGURATION, RC.UPSTREAM_STATUS, RC.DOWNSTREAM_STATUS}
)
PLATFORM = "databricks"
_MAX_OUTPUTS_PER_READ = 3
_MAX_LATER_FAILURE_OUTPUTS = 2
# At most this many later runs of the job are read for the failed task (SPEC L1/L10), as on Airflow.
_LATER_RUNS_READ_LIMIT = 25
_FAILED_RUNS_PER_SWEEP = 200
_ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def _task_summary(run: Run, task: TaskRun) -> dict[str, Any]:
    return {
        "job_id": run.job_id,
        "run_id": run.run_id,
        "task_key": task.task_key,
        "task_run_id": task.run_id,
        "state": task.orchestration_state,
        "try_number": task.try_number,
        "start_date": _iso(task.started),
        "end_date": _iso(task.ended),
        "compute": task.compute,
    }


def _no_dates(run_id: str, run_type: str | None) -> RunDates:
    """A Databricks run has no logical date and no due time: nothing comparable (SPEC L10)."""
    return RunDates(dag_run_id=run_id, run_type=run_type)


def output_text(error: str | None, error_trace: str | None, logs: str | None) -> str:
    """One text from a task run's output, shaped like a log: error, then the trace, then stdout/stderr. Terminal
    colour codes are removed so the pre-classifier and the [triage] marker parser read plain text."""
    parts = []
    if logs:
        parts.append(logs)
    if error_trace:
        parts.append(error_trace)
    if error and (not error_trace or error not in error_trace):
        parts.append(error)
    return _ANSI.sub("", "\n".join(parts)).strip() + "\n"


class DatabricksJobsAdapter(PipelineAdapter):
    platform = PLATFORM

    def __init__(self, client: DatabricksReadClient, *, demo: bool = False, max_log_bytes: int = 50_000,
                 clock: Callable[[], datetime] = utcnow) -> None:
        self._client = client
        self.demo = demo
        self._max_log_bytes = max_log_bytes
        self._clock = clock

    # ------------------------------------------------------------------ basics

    @property
    def read_client(self) -> DatabricksReadClient:
        return self._client

    @property
    def _demo_label(self) -> str | None:
        return DEMO_LABEL if self.is_demo else None

    def read_capabilities(self) -> frozenset[ReadCapability]:
        return DATABRICKS_READ_CAPABILITIES

    def normalize_failure(self, payload: dict[str, Any]) -> PipelineFailureEvent:
        job_id = str(payload.get("dag_id") or payload.get("job_id") or "")
        run_id = str(payload.get("dag_run_id") or payload.get("run_id") or "")
        task_id = payload.get("task_id") or payload.get("task_key")
        if not PIPELINE_ID_RE.match(job_id) or not job_id.isdigit():
            raise ValueError("payload has no valid job id")
        if not RUN_ID_RE.match(run_id) or not run_id.isdigit():
            raise ValueError("payload has no valid run id")
        if task_id is not None and (not isinstance(task_id, str) or not TASK_ID_RE.match(task_id)):
            raise ValueError("payload has an invalid task key")
        try_number = payload.get("try_number")
        return PipelineFailureEvent(
            event_id="evt-" + canonical_hash([PLATFORM, job_id, run_id, task_id, try_number])[:16],
            platform=PLATFORM,
            orchestrator=PLATFORM,
            compute_engine=PLATFORM,
            pipeline_id=job_id,
            pipeline_name=payload.get("job_name") or job_id,
            task_id=task_id,
            task_name=task_id,
            execution_id=run_id,
            platform_run_id=run_id,
            attempt_number=int(try_number) if try_number is not None else None,
            status=str(payload.get("state") or "failed"),
            failure_time=_parse(payload.get("end_date")),
            start_time=_parse(payload.get("start_date")),
            end_time=_parse(payload.get("end_date")),
            error_message=payload.get("exception"),
            environment=payload.get("environment"),
            metadata={"try_number": try_number, "task_run_id": payload.get("task_run_id"),
                      "demo": self._demo_label is not None},
        )

    def _ev(self, req: ReadRequest, *, capability: RC, tool: str, source: str, **kw: Any) -> EvidenceItem:
        return build_evidence(adapter=PLATFORM, platform=PLATFORM, capability=capability.value, tool=tool,
                              source=source, req=req, collected_at=self._clock(), demo_label=self._demo_label, **kw)

    def _guard(self, tool: str, fn: Callable[[], list[EvidenceItem]]) -> ReadResult:
        try:
            return ReadResult(tool=tool, status=ReadStatus.AVAILABLE, evidence=fn())
        except (AdapterError, ValueError) as exc:
            return ReadResult.error(tool, f"{type(exc).__name__}: {exc}")

    # ------------------------------------------------------------------ run snapshot (selector input)

    def task_graph(self, pipeline_id: str) -> dict[str, list[str]] | None:
        try:
            job = self._client.get_job(pipeline_id)
        except (AdapterError, ValueError):
            return None
        return {t.task_key: sorted(d.task_key for d in t.depends_on) for t in job.settings.tasks}

    def get_run_snapshot(self, pipeline_id: str, execution_id: str) -> RunSnapshot:
        """Raises AdapterError if anything cannot be read; callers must treat that as unreadable. A run of another
        job (the run id does not belong to ``pipeline_id``) is unreadable, never another job's state."""
        run = self._run(pipeline_id, execution_id)
        return RunSnapshot(
            dag_id=pipeline_id,
            dag_run_id=execution_id,
            run_state=run.orchestration_state,
            task_instances=[
                TaskInstanceSnapshot(task_id=t.task_key, map_index=None, try_number=t.try_number,
                                     state=t.orchestration_state,
                                     upstream_task_ids=sorted(d.task_key for d in t.depends_on),
                                     start_date=t.started, end_date=t.ended)
                for t in run.tasks if TASK_ID_RE.match(t.task_key)],
        )

    def _run(self, pipeline_id: str, execution_id: str) -> Run:
        run = self._client.get_run(execution_id)
        if run.job_id is None or str(run.job_id) != str(numeric_id(pipeline_id, "job_id")):
            raise AdapterError(f"run {execution_id} does not belong to job {pipeline_id}")
        return run

    def is_paused(self, pipeline_id: str) -> bool | None:
        try:
            return self._client.get_job(pipeline_id).is_paused
        except (AdapterError, ValueError):
            return None

    @staticmethod
    def _payload(run: Run, task: TaskRun, source: str) -> dict[str, Any]:
        return {"dag_id": str(run.job_id), "dag_run_id": str(run.run_id), "task_id": task.task_key,
                "try_number": task.try_number, "task_run_id": task.run_id, "map_index": -1, "state": "failed",
                "start_date": _iso(task.started), "end_date": _iso(task.ended), "logical_date": None,
                "job_name": run.run_name, "source": source}

    @staticmethod
    def _failed_tasks(run: Run) -> list[TaskRun]:
        return [t for t in run.tasks if t.orchestration_state == "failed" and TASK_ID_RE.match(t.task_key)]

    def recent_failures(self, pipeline_id: str, limit: int = 5) -> list[dict[str, Any]]:
        """Failed task runs of the job's recently failed runs (GET only). Raises AdapterError."""
        runs = self._client.list_runs(job_id=pipeline_id, completed_only=True, expand_tasks=True,
                                      limit=max(limit, 1) * 3)
        failed = [r for r in runs if r.orchestration_state == "failed"][:limit]
        return [self._payload(run, task, "poller") for run in failed for task in self._failed_tasks(run)]

    def failure_payload(self, pipeline_id: str, execution_id: str, task_id: str) -> dict[str, Any]:
        """The Diagnose button: a failure payload built from Databricks' own records (GET only)."""
        run = self._run(pipeline_id, execution_id)
        matching = [t for t in run.tasks if t.task_key == task_id]
        failed = [t for t in matching if t.orchestration_state == "failed"]
        if not failed:
            states = sorted({t.orchestration_state for t in matching}) or ["not found"]
            raise AdapterError(f"task {task_id} in run {execution_id} is not failed (state {', '.join(states)})")
        return self._payload(run, failed[0], "diagnose")

    def failed_tasks_since(self, since: datetime) -> list[dict[str, Any]] | None:
        """SPEC Z11.2: completed runs of every job started at or after ``since`` (runs/list without job_id, tasks
        expanded, GET only), reduced to their failed task runs."""
        out = []
        for run in self._client.list_runs(completed_only=True, start_time_from=since, expand_tasks=True,
                                          limit=_FAILED_RUNS_PER_SWEEP):
            if run.job_id is None or run.orchestration_state != "failed":
                continue
            for task in self._failed_tasks(run):
                out.append({"pipeline_id": str(run.job_id), "execution_id": str(run.run_id),
                            "task_id": task.task_key, "try_number": task.try_number, "map_index": -1,
                            "start_date": _iso(task.started), "end_date": _iso(task.ended)})
        return out

    def run_failure_payloads(self, pipeline_id: str, execution_id: str,
                             tasks: list[dict[str, Any]]) -> list[dict[str, Any]] | None:
        """One GET of the run; the poller's payloads when the run has failed, None while it has not."""
        run = self._run(pipeline_id, execution_id)
        if run.orchestration_state != "failed":
            return None
        wanted = {t["task_id"] for t in tasks}
        return [self._payload(run, task, "poller") for task in self._failed_tasks(run) if task.task_key in wanted]

    def list_dag_summaries(self, cap: int = 1000) -> tuple[list[dict[str, Any]], int, bool]:
        """Jobs visible to the read identity (GET only): (jobs, how many were skipped, whether there are more)."""
        jobs, more = self._client.list_jobs(cap=cap)
        out = [{"pipeline_id": str(job.job_id), "name": job.name, "is_paused": job.is_paused, "owners": [],
                "has_import_errors": False} for job in jobs]
        return out, 0, more

    def dag_task_ids(self, dag_id: str) -> list[str]:
        return [t.task_key for t in self._client.get_job(dag_id).settings.tasks if TASK_ID_RE.match(t.task_key)]

    def task_operators(self, pipeline_id: str) -> dict[str, str | None]:
        """Each task's kind (notebook_task, spark_python_task, ...). No Databricks kind is in the fixed suggestion
        table of SPEC Z11.3, so no answer is ever suggested from it."""
        return {t.task_key: t.kind for t in self._client.get_job(pipeline_id).settings.tasks
                if TASK_ID_RE.match(t.task_key)}

    def pipeline(self, dag_id: str) -> dict[str, Any] | None:
        if not PIPELINE_ID_RE.match(dag_id) or not dag_id.isdigit():
            return None
        try:
            job = self._client.get_job(dag_id)
        except DatabricksNotFoundError:
            return None
        kinds = {t.task_key: t.kind for t in job.settings.tasks if TASK_ID_RE.match(t.task_key)}
        return {"pipeline_id": str(job.job_id), "name": job.name, "is_paused": job.is_paused, "owners": [],
                "has_import_errors": False, "task_ids": list(kinds), "task_operators": kinds}

    # ------------------------------------------------------------------ reads

    def _tasks_for(self, req: ReadRequest, run: Run) -> list[TaskRun]:
        if req.task_id is not None:
            return [t for t in run.tasks if t.task_key == req.task_id]
        return self._failed_tasks(run)

    def get_run_output(self, req: ReadRequest) -> ReadResult:
        tool = "get_run_output"

        def read() -> list[EvidenceItem]:
            out: list[EvidenceItem] = []
            run = self._run(req.pipeline_id, req.execution_id)
            for task in self._tasks_for(req, run)[:_MAX_OUTPUTS_PER_READ]:
                if task.run_id is None:
                    continue
                result = self._client.get_task_output(task)
                text = output_text(result.error, result.error_trace, result.logs)
                excerpt = extract_log_excerpt(text, max_bytes=self._max_log_bytes,
                                              original_reference=f"{task.task_key}/task-run-{task.run_id}")
                key = f"{task.task_key}:{task.run_id}"
                source = f"databricks:run_output:{task.task_key}:{task.run_id}"
                common = dict(capability=RC.RUN_LOGS, tool=tool, source=source, timestamp=task.ended,
                              attempt_number=task.try_number,
                              metadata={"task_id": task.task_key, "task_run_id": task.run_id})
                out.append(self._ev(
                    req, category=EvidenceCategory.LOG, key=key,
                    description=f"Task run output for {task.task_key} (task run {task.run_id}), try {task.try_number}",
                    value={"excerpt": excerpt.excerpt, "matched_signatures": excerpt.matched_signatures,
                           "truncated": excerpt.truncated or bool(result.logs_truncated),
                           "original_bytes": len(text.encode("utf-8"))},
                    reliability=Reliability.HIGH, signal_text=excerpt.excerpt,
                    **{**common, "metadata": {**common["metadata"], TRIAGE_MARKERS: parse_marker_values(text)}}))
                if excerpt.stack_trace:
                    out.append(self._ev(
                        req, category=EvidenceCategory.STACK_TRACE, key=key + ":trace",
                        description=f"Stack trace from {task.task_key}, try {task.try_number}",
                        value=excerpt.stack_trace, reliability=Reliability.HIGH, signal_text=excerpt.stack_trace,
                        **common))
            return out

        return self._guard(tool, read)

    def get_run_history(self, req: ReadRequest) -> ReadResult:
        tool = "get_run_history"

        def read() -> list[EvidenceItem]:
            out: list[EvidenceItem] = []
            runs = self._client.list_runs(job_id=req.pipeline_id, limit=req.limit + 1)
            others = [r for r in runs if str(r.run_id) != req.execution_id][: req.limit]
            out.append(self._ev(
                req, capability=RC.RUN_HISTORY, tool=tool, key="job_runs",
                source=f"databricks:runs:{req.pipeline_id}", category=EvidenceCategory.RUN_HISTORY,
                description=f"{len(others)} most recent other runs of job {req.pipeline_id}",
                value=[{"run_id": r.run_id, "state": r.orchestration_state, "trigger": r.trigger,
                        "start_date": _iso(r.started), "end_date": _iso(r.ended)} for r in others],
                reliability=Reliability.MEDIUM, timestamp=self._clock()))

            active = [r for r in self._client.list_runs(job_id=req.pipeline_id, active_only=True)
                      if str(r.run_id) != req.execution_id]
            out.append(self._ev(
                req, capability=RC.RUN_HISTORY, tool=tool, key="active_runs",
                source=f"databricks:runs:{req.pipeline_id}:active", category=EvidenceCategory.RUN_HISTORY,
                description=f"{len(active)} other active run(s) of job {req.pipeline_id}",
                value=[{"run_id": r.run_id, "state": r.orchestration_state} for r in active],
                reliability=Reliability.HIGH, timestamp=self._clock(),
                metadata={CONCURRENCY: "OVERLAP_CONFIRMED" if active else "NONE_CONFIRMED"}))

            if req.task_id is None:
                return out
            run = self._run(req.pipeline_id, req.execution_id)
            current = self._tasks_for(req, run)
            if not current:
                return out
            failed = current[0]
            out += self._overlapping(req, tool, runs, failed)
            later, checked = self._later_runs_of_task(req, failed)
            if later is not None:
                out.append(later)
            shared = self._shared_compute(req, tool, run, failed, checked)
            if shared is not None:
                out.append(shared)
            return out

        return self._guard(tool, read)

    def _overlapping(self, req: ReadRequest, tool: str, runs: list[Run], failed: TaskRun) -> list[EvidenceItem]:
        if failed.started is None or failed.ended is None:
            return []
        overlapping = [r for r in runs if str(r.run_id) != req.execution_id and r.started
                       and r.started < failed.ended and (r.ended is None or r.ended > failed.started)]
        if not overlapping:
            return []
        finished = [r for r in overlapping if r.orchestration_state not in ACTIVE_STATES and r.ended
                    and r.ended > failed.ended]
        all_done = len(finished) == len(overlapping)
        return [self._ev(
            req, capability=RC.RUN_HISTORY, tool=tool, key="overlapping_runs",
            source=f"databricks:runs:{req.pipeline_id}:overlapping", category=EvidenceCategory.RUN_HISTORY,
            description=(f"{len(overlapping)} other run(s) of job {req.pipeline_id} overlapped the failed task; "
                         f"{len(finished)} have since reached a terminal state"),
            value=[{"run_id": r.run_id, "state": r.orchestration_state, "start_date": _iso(r.started),
                    "end_date": _iso(r.ended)} for r in overlapping],
            reliability=Reliability.HIGH,
            timestamp=max((r.ended for r in finished if r.ended), default=None) if all_done else None,
            # DIRECT: it observes the overlapping runs themselves reaching a terminal state
            metadata={CAUSE_CLEARED_CANDIDATE: all_done, CAUSE_CLEARED_BASIS: BASIS_DIRECT,
                      CAUSE_CLEARED_FOR: ["CONCURRENCY"]})]

    def _later_runs_of_task(self, req: ReadRequest, failed: TaskRun
                            ) -> tuple[EvidenceItem | None, dict[str, Any] | None]:
        """Later runs of the job in which the failed task ran again. A Databricks run has no comparable date, so a
        later success never confirms a fix (SPEC L10, the module docstring); it is still shown, with the reason, and
        a later failure with its signals says the cause is still there."""
        if failed.ended is None or req.task_id is None:
            return None, None
        later_runs = [r for r in self._client.list_runs(job_id=req.pipeline_id, completed_only=True,
                                                        start_time_from=failed.ended, expand_tasks=True,
                                                        limit=_LATER_RUNS_READ_LIMIT)
                      if str(r.run_id) != req.execution_id]
        pairs = [(r, t) for r in later_runs for t in r.tasks if t.task_key == req.task_id]
        successes = [(r, t) for r, t in pairs if t.orchestration_state == "success" and t.ended
                     and t.ended > failed.ended]
        failures = sorted(((r, t) for r, t in pairs if t.orchestration_state == "failed"),
                          key=lambda p: p[1].ended or failed.ended, reverse=True)
        checked = {"task_id": req.task_id, "read": len(pairs), "read_limit": _LATER_RUNS_READ_LIMIT,
                   "later_successes": sorted({str(r.run_id) for r, _ in successes})}
        if not pairs:
            return None, checked
        failed_dates = _no_dates(req.execution_id, None)
        not_counted = [{"dag_run_id": str(r.run_id), "run_type": r.trigger,
                        "reason": compare_run_dates(failed_dates, _no_dates(str(r.run_id), r.trigger)).reason}
                       for r, _ in successes]
        signals = []
        for r, t in failures[:_MAX_LATER_FAILURE_OUTPUTS]:
            try:
                result = self._client.get_task_output(t)
                found = sorted({m.normalized_signal.value
                                for m in normalize(output_text(result.error, result.error_trace, result.logs))})
            except (AdapterError, ValueError):
                found = []
            signals.append({"dag_run_id": str(r.run_id), "try_number": t.try_number, "end_date": _iso(t.ended),
                            "signals": found})
        newest_end = max((t.ended for _, t in pairs if t.ended), default=None)
        item = self._ev(
            req, capability=RC.RUN_HISTORY, tool="get_run_history", key=f"later_runs:{req.task_id}",
            source=f"databricks:runs_since:{req.pipeline_id}:{req.task_id}", category=EvidenceCategory.RUN_HISTORY,
            description=(f"Task {req.task_id} succeeded in {len(successes)} later run(s), none of which counts as "
                         f"confirming a fix (a Databricks run has no comparable date), and failed in {len(failures)} "
                         f"after the failure at {_iso(failed.ended)}"),
            value={"later_successes": [], "not_counted": not_counted, "later_failures": signals},
            reliability=Reliability.MEDIUM, timestamp=newest_end,
            metadata={CAUSE_CLEARED_CANDIDATE: False, CAUSE_CLEARED_BASIS: BASIS_DIRECT,
                      CAUSE_CLEARED_FOR: sorted(MANUAL_FIX_CATEGORIES),
                      LATER_TASK_RUNS: {"successes": 0, "failures": signals, "confirming_run": None,
                                        "not_counted": not_counted}})
        return item, checked

    def _shared_compute(self, req: ReadRequest, tool: str, run: Run, failed: TaskRun,
                        checked: dict[str, Any] | None) -> EvidenceItem | None:
        """Other tasks of the same run, on the same compute, that started after the failed task ended and succeeded.
        They share the run's compute and network with it, so they only let us infer the cause cleared: INFERRED,
        capped at MEDIUM (SPEC L1), and only for transient infrastructure causes. A task that runs because the failed
        one failed (run_if AT_LEAST_ONE_FAILED, for example a reachability check) counts like any other: it ran on
        the same compute after the failure."""
        if failed.ended is None:
            return None
        later = [t for t in run.tasks if t.task_key != failed.task_key and t.compute == failed.compute
                 and t.orchestration_state == "success" and t.started and t.started >= failed.ended]
        resource = f"the compute of job run {run.run_id} ({failed.compute})"
        return self._ev(
            req, capability=RC.RUN_HISTORY, tool=tool, key=f"shared_compute:{run.run_id}",
            source=f"databricks:run:{run.run_id}:shared_compute", category=EvidenceCategory.RUN_HISTORY,
            description=(f"{len(later)} other task(s) on {resource} started after the failure at "
                         f"{_iso(failed.ended)} and succeeded"),
            value={"compute": failed.compute, "failure_end": _iso(failed.ended),
                   "later_successes": [_task_summary(run, t) for t in later]},
            reliability=Reliability.MEDIUM,
            timestamp=max((t.ended for t in later if t.ended), default=None),
            metadata={CAUSE_CLEARED_CANDIDATE: bool(later), CAUSE_CLEARED_BASIS: BASIS_INFERRED,
                      SHARED_RESOURCE: resource,
                      **({SAME_TASK_LATER: checked} if checked is not None else {}),
                      CAUSE_CLEARED_FOR: ["NETWORK_CONNECTIVITY", "INFRASTRUCTURE", "RESOURCE_QUOTA"]})

    def get_task_state(self, req: ReadRequest) -> ReadResult:
        tool = "get_task_state"
        if req.task_id is None:
            return ReadResult.error(tool, "task_id is required")

        def read() -> list[EvidenceItem]:
            run = self._run(req.pipeline_id, req.execution_id)
            tasks = self._tasks_for(req, run)
            return [self._ev(
                req, capability=RC.RUN_HISTORY, tool=tool, key=f"ti:{req.task_id}",
                source=f"databricks:run:{req.execution_id}:task:{req.task_id}", category=EvidenceCategory.STATE,
                description=f"Current state of task {req.task_id} in run {req.execution_id} (orchestrator state)",
                value=[_task_summary(run, t) for t in tasks], reliability=Reliability.HIGH, timestamp=self._clock(),
                metadata={"state_kind": "orchestrator_task_state",
                          OBSERVED_TASK_STATES: [{"task_id": t.task_key, "map_index": -1, "attempt": t.try_number,
                                                  "state": t.orchestration_state} for t in tasks]})]

        return self._guard(tool, read)

    def get_pipeline_state(self, req: ReadRequest) -> ReadResult:
        tool = "get_pipeline_state"

        def read() -> list[EvidenceItem]:
            run = self._run(req.pipeline_id, req.execution_id)
            counts: dict[str, int] = {}
            for t in run.tasks:
                counts[t.orchestration_state] = counts.get(t.orchestration_state, 0) + 1
            return [self._ev(
                req, capability=RC.RUN_HISTORY, tool=tool, key="job_run",
                source=f"databricks:run:{req.execution_id}", category=EvidenceCategory.STATE,
                description=f"Job run {req.execution_id} state {run.orchestration_state}",
                value={"state": run.orchestration_state, "trigger": run.trigger, "task_state_counts": counts,
                       "failed_tasks": sorted(t.task_key for t in self._failed_tasks(run)),
                       "repairs": len([h for h in run.repair_history if h.type == "REPAIR"])},
                reliability=Reliability.HIGH, timestamp=self._clock(),
                metadata={"state_kind": "orchestrator_run_state"})]

        return self._guard(tool, read)

    def get_configuration(self, req: ReadRequest) -> ReadResult:
        tool = "get_configuration"

        def read() -> list[EvidenceItem]:
            job = self._client.get_job(req.pipeline_id)
            value: dict[str, Any] = {"job": {"max_concurrent_runs": job.settings.max_concurrent_runs,
                                             "timeout_seconds": job.settings.timeout_seconds,
                                             "is_paused": job.is_paused,
                                             "scheduled": job.settings.schedule is not None}}
            if req.task_id is not None:
                task = next((t for t in job.settings.tasks if t.task_key == req.task_id), None)
                if task is None:
                    raise AdapterError(f"task {req.task_id} not found in job {req.pipeline_id}")
                value["task"] = {"kind": task.kind, "max_retries": task.max_retries,
                                 "timeout_seconds": task.timeout_seconds, "run_if": task.run_if,
                                 "depends_on": sorted(d.task_key for d in task.depends_on)}
            return [self._ev(
                req, capability=RC.CONFIGURATION, tool=tool, key=f"config:{req.task_id}",
                source=f"databricks:job:{req.pipeline_id}", category=EvidenceCategory.CONFIGURATION,
                description=f"Job configuration for {req.pipeline_id} (parameter values withheld)",
                value=value, reliability=Reliability.HIGH, timestamp=self._clock())]

        return self._guard(tool, read)

    def _neighbour_status(self, req: ReadRequest, tool: str, upstream: bool) -> ReadResult:
        if req.task_id is None:
            return ReadResult.error(tool, "task_id is required")

        def read() -> list[EvidenceItem]:
            run = self._run(req.pipeline_id, req.execution_id)
            me = next((t for t in run.tasks if t.task_key == req.task_id), None)
            if me is None:
                raise AdapterError(f"task {req.task_id} not found in run {req.execution_id}")
            if upstream:
                related = sorted(d.task_key for d in me.depends_on)
            else:
                related = sorted(t.task_key for t in run.tasks if req.task_id in {d.task_key for d in t.depends_on})
            states = [_task_summary(run, t) for t in run.tasks if t.task_key in related]
            direction = "upstream" if upstream else "downstream"
            out = [self._ev(
                req, capability=RC.UPSTREAM_STATUS if upstream else RC.DOWNSTREAM_STATUS, tool=tool,
                key=f"{direction}:{req.task_id}", source=f"databricks:{direction}:{req.task_id}",
                category=EvidenceCategory.UPSTREAM if upstream else EvidenceCategory.DOWNSTREAM,
                description=f"{direction.capitalize()} tasks of {req.task_id} in run {req.execution_id}",
                value={"task_ids": related, "task_instances": states}, reliability=Reliability.HIGH,
                timestamp=self._clock())]
            if upstream and me.orchestration_state == "failed" and me.ended is not None:
                out += self._upstream_rerun(req, tool, run, me, [t for t in run.tasks if t.task_key in related])
            return out

        return self._guard(tool, read)

    def _upstream_rerun(self, req: ReadRequest, tool: str, run: Run, failed: TaskRun,
                        upstream: list[TaskRun]) -> list[EvidenceItem]:
        """An upstream task in the job's own graph (depends_on, a declared dependency, SPEC L1) that succeeded in
        this same run after the failure, i.e. it was repaired since. DIRECT cause-cleared evidence."""
        assert failed.ended is not None
        return [self._ev(
            req, capability=RC.UPSTREAM_STATUS, tool=tool, key=f"upstream-rerun:{t.task_key}",
            source=f"databricks:upstream:{req.task_id}:{t.task_key}", category=EvidenceCategory.UPSTREAM,
            description=(f"Upstream task {t.task_key} (in the job's own graph) succeeded in this run at "
                         f"{_iso(t.ended)}, after the failure at {_iso(failed.ended)}"),
            value=_task_summary(run, t), reliability=Reliability.HIGH, timestamp=t.ended,
            metadata={CAUSE_CLEARED_CANDIDATE: True, CAUSE_CLEARED_BASIS: BASIS_DIRECT,
                      CAUSE_CLEARED_FOR: ["UPSTREAM_DEPENDENCY"],
                      DECLARED_DEPENDENCY: {"dag_id": req.pipeline_id, "task_id": t.task_key,
                                            "declared_by": "dag_graph"}})
            for t in upstream if t.orchestration_state == "success" and t.ended and t.ended > failed.ended]

    def get_upstream_status(self, req: ReadRequest) -> ReadResult:
        return self._neighbour_status(req, "get_upstream_status", upstream=True)

    def get_downstream_status(self, req: ReadRequest) -> ReadResult:
        return self._neighbour_status(req, "get_downstream_status", upstream=False)


def _parse(value: Any) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return value
    if isinstance(value, (int, float)):
        return from_millis(value)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
