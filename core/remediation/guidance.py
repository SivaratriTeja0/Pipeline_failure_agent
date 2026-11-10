"""Plain-language guidance per failure category and signal (Phase 2.3). Deterministic: written by code, not a model.

A Solution card without a model (MOCK) used to show scripted placeholder prose. It now shows this guidance, which
names the task, the run, the DAG and the exact log line that matched, and says what to do. A real model's prose still
wins when it passes every check (core/remediation/solution_card.py); this guidance is its fallback.

The signal's guidance is used only when the diagnosed category is one of that signal's candidates (SPEC Part E);
otherwise the category's guidance is used, so the card never contradicts the diagnosis. The log line is untrusted
text: it is scrubbed of secrets and PII by the card builder and shown as plain text only.

Placeholders: {task}, {run} and {dag} are replaced by the incident's own identifiers. {variable} is the missing
Airflow Variable's name, inert (a code span), only when it matches a strict pattern and passes the scrubbers unchanged;
otherwise "named in the log line". Nothing else is substituted.
"""

import re

from pydantic import BaseModel

from core.evidence.normalizer import NormalizedSignal as NS
from core.models.enums import ContentKind, EvidenceCategory, TemporalLabel
from core.models.report import UniversalTriageReport
from core.taxonomy.categories import FailureCategory as FC
from core.taxonomy.preclassifier import CANDIDATES


class Guide(BaseModel):
    reading: str          # a short noun phrase: "A missing Airflow Connection"
    explanation: str      # one sentence on what it means
    steps: tuple[str, ...]


class SignalLine(BaseModel):
    signal: str
    line: str
    evidence_id: str


_MEMORY_STEPS = ("Check whether run {run} processed much more data than recent runs of {dag}.",
                 "Give task {task} more memory (its pool, queue, executor_config or worker size), or make it process "
                 "the data in smaller batches.")
_NETWORK_STEPS = ("Check that the host named in the log line is up and reachable from the Airflow workers (DNS, "
                  "firewall, VPN).",
                  "If the service was down for a while, confirm it is back before running task {task} again.")
_SCHEMA_STEPS = ("Compare the columns task {task} reads with the source's current columns; the log line names the one "
                 "that failed.",
                 "Restore the column in the source, or update the task's query or code in your repository to the new "
                 "name or type, and deploy as usual.")
_ACCESS_STEPS = ("Find which Airflow Connection task {task} uses (its conn_id in the DAG code) and which account it "
                 "signs in as.",
                 "Check that account's access to the object named in the log line, and grant what is missing in the "
                 "system that owns it.")
_DQ_STEPS = ("Open the data-quality results for run {run}: which rule failed and how many rows.",
             "Correct the bad records at their source, or change the rule if the rule itself is wrong.")

CATEGORY_GUIDANCE: dict[FC, Guide] = {
    FC.SOURCE_SCHEMA_DRIFT: Guide(reading="A change in the source's columns", explanation="A column the task reads is "
                                  "missing, renamed or has a different type in the source.", steps=_SCHEMA_STEPS),
    FC.DATA_QUALITY: Guide(reading="A data-quality problem", explanation="The data that reached the task broke a "
                           "quality rule.", steps=_DQ_STEPS),
    FC.VOLUME_ANOMALY: Guide(reading="An unusual amount of data", explanation="The run received far more or far fewer "
                             "rows than usual.", steps=(
                                 "Compare the row counts of run {run} with recent runs of {dag}.",
                                 "Check with the source owner whether the change is expected (a holiday, a backfill, a "
                                 "late or partial load) before running task {task} again.")),
    FC.CODE_LOGIC_BUG: Guide(reading="A bug in the task's code", explanation="The task's own code failed on the data or "
                             "input it received.", steps=(
                                 "Open the stack trace in the log of task {task}: its last lines show the line of code "
                                 "and the error.",
                                 "Fix the code in your repository so it handles that case, and deploy as usual.")),
    FC.INFRASTRUCTURE: Guide(reading="A problem with the machine running the task", explanation="The worker or node "
                             "that ran the task failed or ran short of a resource.", steps=(
                                 "Check the worker or node events around the failure time of run {run} (restarts, "
                                 "evictions, full disks).",
                                 "Fix or replace the unhealthy worker, or move task {task} to a healthier queue.")),
    FC.ORCHESTRATION_STATE: Guide(reading="An Airflow scheduling problem", explanation="Airflow lost track of the task "
                                  "or left it in a stuck state.", steps=(
                                      "Check the scheduler and worker logs around the failure time of run {run}.",
                                      "If it keeps happening, look at the scheduler's health and the workers' "
                                      "heartbeat settings.")),
    FC.UPSTREAM_DEPENDENCY: Guide(reading="A failure upstream", explanation="Something the task depends on failed or "
                                  "was not ready.", steps=(
                                      "Open the upstream task or source named in the log and fix its cause first.",
                                      "When the upstream has succeeded, task {task} can run again.")),
    FC.CONFIGURATION: Guide(reading="A configuration problem", explanation="A setting, connection or object the task "
                            "needs is missing or wrong.", steps=(
                                "Find the setting named in the log line and where it is managed (Airflow Connections "
                                "or Variables, or your deployment config).",
                                "Correct it there with your own account, or correct the reference in the DAG code of "
                                "{dag}.")),
    FC.SECURITY_AUTHORIZATION: Guide(reading="A refused login or access", explanation="The system the task connects to "
                                     "refused its login or its access.", steps=_ACCESS_STEPS),
    FC.NETWORK_CONNECTIVITY: Guide(reading="A network problem", explanation="The task could not reach a service it "
                                   "needs.", steps=_NETWORK_STEPS),
    FC.RESOURCE_QUOTA: Guide(reading="A resource or quota limit", explanation="The task hit a memory, quota or rate "
                             "limit.", steps=(
                                 "Check which limit the log line names and how close recent runs of {dag} came to it.",
                                 "Raise the limit, give task {task} more resources, or make it process less at once.")),
    FC.CONCURRENCY: Guide(reading="Two jobs getting in each other's way", explanation="Another run or job used the same "
                          "data or lock at the same time.", steps=(
                              "Find which other run or job was active at the failure time of run {run}.",
                              "Schedule them so they do not overlap, or let task {task} wait for the other to finish.")),
    FC.TRANSIENT_RECOVERED: Guide(reading="A short-lived problem", explanation="The task failed once and then succeeded "
                                  "on its next attempt.", steps=(
                                      "Nothing needs fixing. If it happens often, look at what the failed attempt's "
                                      "log shows.",)),
    FC.OTHER_UNKNOWN: Guide(reading="An unrecognised failure", explanation="The failure did not match a known "
                            "pattern.", steps=(
                                "Read the full log of task {task} in run {run}; the last error lines usually name the "
                                "cause.",
                                "Fix what the log shows, or ask the owner of {dag}.")),
}

# What to watch after an approved retry, per category (AUTO_RETRY cards). Never "retry until it works": the agent
# re-investigates a failed recovery once per cycle and escalates at MAX_HEALING_CYCLES (SPEC L10).
_ESCALATES = "the agent re-investigates once and then escalates; it never retries in a loop."
_FIX_RETRY = ("If task {task} fails again with the same error, the fix has not taken effect: check what was changed "
              "before anything is retried again; " + _ESCALATES)
RETRY_WATCH: dict[FC, str] = {
    FC.NETWORK_CONNECTIVITY: ("If task {task} fails again with the same connection error, the service it calls is still "
                              "unreachable: check the host named in the log line before anything is retried again; "
                              + _ESCALATES),
    FC.INFRASTRUCTURE: ("If task {task} fails again on a worker, the machine problem has not cleared: check the worker's "
                        "health and free disk and memory before anything is retried again; " + _ESCALATES),
    FC.RESOURCE_QUOTA: ("If task {task} fails again with the same memory, quota or rate-limit error, the limit is still "
                        "being hit: raise the limit or reduce the load before anything is retried again; " + _ESCALATES),
    FC.UPSTREAM_DEPENDENCY: ("If task {task} fails again, what it depends on is still not ready: check the upstream run "
                             "for the same date before anything is retried again; " + _ESCALATES),
    FC.CONCURRENCY: ("If task {task} fails again on a lock or conflict, another job is still using the same data: wait "
                     "for it to finish before anything is retried again; " + _ESCALATES),
    FC.ORCHESTRATION_STATE: ("If task {task} sticks or fails again without an error of its own, Airflow's scheduler or "
                             "workers still need attention before anything is retried again; " + _ESCALATES),
    FC.TRANSIENT_RECOVERED: ("If task {task} fails again, the problem was not as short-lived as it looked: read the new "
                             "attempt's log before anything is retried again; " + _ESCALATES),
    FC.SOURCE_SCHEMA_DRIFT: _FIX_RETRY,
    FC.DATA_QUALITY: _FIX_RETRY,
    FC.VOLUME_ANOMALY: _FIX_RETRY,
    FC.CODE_LOGIC_BUG: _FIX_RETRY,
    FC.CONFIGURATION: _FIX_RETRY,
    FC.SECURITY_AUTHORIZATION: _FIX_RETRY,
    FC.OTHER_UNKNOWN: ("If task {task} fails again, read the new attempt's log before anything is retried again; "
                       + _ESCALATES),
}

SIGNAL_GUIDANCE: dict[NS, Guide] = {
    NS.SCHEMA_COLUMN_MISMATCH: Guide(reading="A column the task needs is missing", explanation="The task's query names "
                                     "a column the source no longer has, or has under another name or type.",
                                     steps=_SCHEMA_STEPS),
    NS.AUTHORIZATION_FAILURE: Guide(reading="A refused login or access", explanation="The system the task connects to "
                                    "refused its login or its access.", steps=_ACCESS_STEPS),
    NS.RESOURCE_MEMORY_FAILURE: Guide(reading="Running out of memory", explanation="The task needed more memory than it "
                                      "was given.", steps=_MEMORY_STEPS),
    NS.NETWORK_CONNECTIVITY_FAILURE: Guide(reading="A dropped or refused network connection", explanation="The "
                                           "connection to a service the task uses was refused or dropped.",
                                           steps=_NETWORK_STEPS),
    NS.TIMEOUT: Guide(reading="A timeout", explanation="The task waited longer than its limit for something (a "
                      "service, a query or a file).", steps=(
                          "Check what the log line says the task was waiting for.",
                          "If that service or source is slow, fix it there or raise the task's timeout; if a sensor "
                          "waited for data that never came, check the upstream that produces it.")),
    NS.MISSING_OBJECT: Guide(reading="A missing table or object", explanation="A table or object the task needs does "
                             "not exist where it looks.", steps=(
                                 "Check that the object named in the log line exists in the expected database and "
                                 "schema, spelled the same way.",
                                 "If an upstream job creates it, check that job ran; otherwise create it or fix the "
                                 "name in the task's code.")),
    NS.QUOTA_EXCEEDED: Guide(reading="A quota or rate limit", explanation="A service the task calls refused it for "
                             "exceeding a quota or rate limit.", steps=(
                                 "Check the quota or rate limit of the service named in the log line.",
                                 "Raise the limit with the service owner, or make task {task} send fewer requests at "
                                 "once.")),
    NS.DQ_GATE_FAILURE: Guide(reading="A failed data-quality check", explanation="A data-quality check stopped the "
                              "run.", steps=_DQ_STEPS),
    NS.UPSTREAM_FAILED: Guide(reading="A failed upstream task", explanation="An upstream task in the same run failed, "
                              "so this task could not start.", steps=(
                                  "Open the failed upstream task of run {run} and fix its cause first; it has its own "
                                  "incident.",
                                  "Task {task} needs no change of its own.")),
    NS.DUPLICATE_KEY: Guide(reading="A duplicate key", explanation="The task tried to write a row whose key already "
                            "exists in the target.", steps=(
                                "Check whether an earlier attempt of run {run} already wrote part of the data, or "
                                "whether the source sent duplicates.",
                                "Remove the duplicates in the source data, or make the write an upsert in your code, "
                                "before running task {task} again.")),
    NS.IMPORT_FAILURE: Guide(reading="A missing Python package", explanation="The task's code imports a package or name "
                             "that is not installed on the Airflow workers.", steps=(
                                 "Check which package the log line names and whether it is in your Airflow image or "
                                 "requirements file.",
                                 "Add or pin the package in the image or requirements and redeploy, or fix the import "
                                 "in the DAG code of {dag}.")),
    NS.PROCESS_KILLED: Guide(reading="The task being stopped for using too much memory", explanation="The operating "
                             "system stopped the task, usually because it used more memory than allowed.",
                             steps=_MEMORY_STEPS),
    NS.DISK_FULL: Guide(reading="A full disk", explanation="The worker running the task ran out of disk space.", steps=(
        "Free space or add disk on the worker that ran task {task} (temporary files, old logs).",
        "If the task writes large temporary files, point them at a volume with room, or clean them up at the end of "
        "the task.")),
    NS.TLS_FAILURE: Guide(reading="A certificate problem", explanation="A secure connection failed its certificate "
                          "check: the certificate expired, is self-signed, or names another host.", steps=(
                              "Check the certificate of the server named in the log line: its expiry date and host "
                              "name.",
                              "Renew the certificate on that server, or install the right CA bundle on the Airflow "
                              "workers. Do not turn certificate checks off.")),
    NS.LOCK_CONTENTION: Guide(reading="A database lock", explanation="Another job or session held a lock the task "
                              "needed (a deadlock or a lock wait timeout).", steps=(
                                  "Find which job or session held the lock on the object in the log line at the "
                                  "failure time of run {run}.",
                                  "Schedule the two so they do not overlap, or shorten the other job's transaction.")),
    NS.UNDEFINED_CONNECTION: Guide(reading="A missing Airflow Connection", explanation="The task uses an Airflow "
                                   "Connection id that does not exist in this Airflow.", steps=(
                                       "In Airflow, open Admin > Connections and look for the connection id named in "
                                       "the log line; the spelling must match exactly.",
                                       "Create the connection there with your own account, or correct the conn_id in "
                                       "the DAG code of {dag}.")),
    NS.MISSING_VARIABLE: Guide(reading="A missing Airflow Variable", explanation="The task reads an Airflow Variable "
                               "that does not exist.", steps=(
                                   "In Airflow, open Admin > Variables and look for the Variable {variable}.",
                                   "Add it there with your own account, or correct its name in the DAG code of {dag}.")),
    NS.WORKER_LOST: Guide(reading="A lost worker", explanation="The worker running the task crashed, was evicted or "
                          "restarted while the task ran.", steps=(
                              "Check the worker or pod events around the failure time of run {run} for evictions, "
                              "restarts or node problems.",
                              "If the node was short of memory or disk, give task {task} more room or move it to a "
                              "larger queue.")),
    NS.ZOMBIE_TASK: Guide(reading="A task Airflow lost contact with", explanation="Airflow stopped hearing from the "
                          "running task and marked it as a zombie.", steps=(
                              "Check the scheduler and worker logs around the failure time of run {run}; this usually "
                              "follows a worker restart or a missed heartbeat.",
                              "If it keeps happening, give task {task} more resources or look at the worker's "
                              "health.")),
    NS.INVALID_PARAMETER_VALUE: Guide(reading="A request the platform refused", explanation="A platform the task "
                                      "called (for example Databricks) refused the request because a parameter was "
                                      "missing or invalid.", steps=(
                                          "Read the platform's message in the log line: it names the parameter it "
                                          "refused.",
                                          "Correct that setting in the task's configuration in the DAG code of {dag} "
                                          "(for a Databricks task: its cluster, notebook or job settings).")),
}

_LOG_CATEGORIES = frozenset({EvidenceCategory.LOG, EvidenceCategory.STACK_TRACE, EvidenceCategory.ERROR})
# A Python exception line: "TypeError: ...", "airflow.exceptions.AirflowException: ...".
_EXCEPTION_LINE = re.compile(r"^[A-Za-z_][\w.]*(Error|Exception|Exit|Interrupt|Failure)\b")


def primary_signal(report: UniversalTriageReport) -> SignalLine | None:
    """The recognised log line of the failed attempt: one the root cause cites first, then one the primary failure
    cites, then any current log item of this execution. Evidence from other runs is never used."""
    items = [e for e in report.evidence if e.normalized_signal and e.raw_signal and e.category in _LOG_CATEGORIES
             and e.content_kind is ContentKind.TEXT
             and e.execution_id == report.execution_id and e.temporal_label is TemporalLabel.CURRENT
             and e.normalized_signal != NS.UNRECOGNIZED.value]
    rank = {i: n for n, i in enumerate([*report.root_cause.evidence_ids, *report.primary_failure.evidence_ids])}
    items.sort(key=lambda e: rank.get(e.evidence_id, len(rank)))
    if items:
        first = items[0]
        return SignalLine(signal=first.normalized_signal or "", line=first.raw_signal or "",
                          evidence_id=first.evidence_id)
    # No recognised signal: the last line of the failed attempt's stack trace is the exception itself.
    for e in report.evidence:
        if (e.category is EvidenceCategory.STACK_TRACE and e.content_kind is ContentKind.TEXT and isinstance(e.value, str)
                and e.execution_id == report.execution_id and e.temporal_label is TemporalLabel.CURRENT):
            raised = [ln.strip() for ln in e.value.splitlines() if _EXCEPTION_LINE.match(ln.strip())]
            if raised:
                return SignalLine(signal=NS.UNRECOGNIZED.value, line=raised[-1], evidence_id=e.evidence_id)
    return None


def guidance_for(report: UniversalTriageReport, signal: SignalLine | None = None) -> Guide:
    """The signal's guidance when it fits the diagnosed category (one of its Part E candidates), else the category's."""
    signal = signal if signal is not None else primary_signal(report)
    if signal is not None:
        try:
            ns = NS(signal.signal)
        except ValueError:
            ns = None
        if ns in SIGNAL_GUIDANCE and report.failure_category in CANDIDATES.get(ns, ()):
            return SIGNAL_GUIDANCE[ns]
    return CATEGORY_GUIDANCE[report.failure_category]


NAMED_IN_THE_LOG = "named in the log line"


def fill(text: str, *, task: str, run: str, dag: str, variable: str = NAMED_IN_THE_LOG) -> str:
    return (text.replace("{task}", task).replace("{run}", run).replace("{dag}", dag)
            .replace("{variable}", variable))
