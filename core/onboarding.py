"""Onboarding: turn a person's answers about each task into a TaskExecutionPolicy (spec C5).

Only facts the agent cannot read from the orchestrator are asked. Nothing is assumed: "dont_know" maps
to the unknown value of each field. Unknown idempotency or state mechanism makes rerun safety UNKNOWN
(rules R5/R9/R10/R13), so such a task is never re-run automatically until someone answers. Healing stays
disabled on every registration built here.
"""

from collections.abc import Mapping

from core.models.enums import StateMechanism, TaskType, WriteMode
from core.models.guided import TaskAnswers
from core.models.pipeline import PipelineRegistration
from core.models.policy import TaskExecutionPolicy

# Phase 2.1a: shown when importing pipelines. Airflow cannot tell whether a failed task wrote to its target.
MARKER_TIP = ("Airflow cannot tell the agent whether a failed task wrote to its target, so such a task is never "
              "re-run automatically. To make a task eligible, copy dag_helpers/triage_marker.py into your DAG "
              "repository and call before_first_write() before the task's first write (and wrap the write in "
              "writing()). It logs one [triage] line, only where it is true.")

# Why each question matters, shown next to it in the UI.
QUESTION_HELP: dict[str, str] = {
    "writes": "How the task changes its target decides whether running it twice could duplicate or lose "
              "rows. 'Don't know' is fine: the agent will then refuse automatic re-runs for this task.",
    "repeat_safe": "Safe to repeat (idempotent) means running it again gives the same result as running it "
                   "once. Only you can know this; the agent never assumes it. Yes means: the same final state "
                   "whether a failed attempt wrote fully, partly or not at all (e.g. INSERT OVERWRITE of the run's "
                   "partition, MERGE or upsert by a stable key, a full refresh, a snapshot named by the run's date; "
                   "not appending rows or generated keys), and no external side effects that must not repeat "
                   "(emails, payment or other API calls, queue messages, ledger rows). For overwrite and upsert "
                   "tasks you can later make an owner idempotency declaration on Register Pipeline.",
    "state": "Some tasks remember where they stopped (a watermark or checkpoint). A rerun after a partial "
             "run could skip or repeat data, so the agent needs to know.",
    "overlap": "Whether two runs of this task may run at the same time. If not, the agent blocks a rerun "
               "while another run is active.",
}

_WRITES: dict[str, tuple[TaskType, WriteMode]] = {
    "append": (TaskType.APPEND, WriteMode.APPEND),
    "overwrite": (TaskType.OVERWRITE, WriteMode.OVERWRITE),
    "upsert": (TaskType.UPSERT, WriteMode.UPSERT),
    "merge": (TaskType.INCREMENTAL_MERGE, WriteMode.MERGE),
    "none": (TaskType.VALIDATION_ONLY, WriteMode.NONE),
    # task_type is required by the model; APPEND is the most conservative shape, and write_mode stays UNKNOWN
    "dont_know": (TaskType.APPEND, WriteMode.UNKNOWN),
}
_REPEAT: dict[str, bool | None] = {"yes": True, "no": False, "dont_know": None}
_STATE: dict[str, StateMechanism] = {"watermark": StateMechanism.WATERMARK, "checkpoint": StateMechanism.CHECKPOINT,
                                     "none": StateMechanism.NONE, "dont_know": StateMechanism.UNKNOWN}
_OVERLAP: dict[str, str] = {"allowed": "allow_overlap", "not_allowed": "forbid_overlap", "dont_know": "unknown"}


class OnboardingError(ValueError):
    """The answers do not cover the DAG's tasks exactly."""


def policy_from_answers(answers: TaskAnswers) -> TaskExecutionPolicy:
    task_type, write_mode = _WRITES[answers.writes]
    return TaskExecutionPolicy(task_type=task_type, write_mode=write_mode, idempotent=_REPEAT[answers.repeat_safe],
                               state_mechanism=_STATE[answers.state],
                               concurrency_behavior=_OVERLAP[answers.overlap])


def answers_from_policy(policy: TaskExecutionPolicy) -> TaskAnswers | None:
    """The four answers that give exactly this policy, or None when no answers do (a task type or field the
    questions cannot express, e.g. full_refresh or a risk field set). Exact: policy_from_answers of the result
    equals the policy, field for field, so saving these answers unchanged never changes the policy."""
    writes = next((k for k, v in _WRITES.items() if v == (policy.task_type, policy.write_mode)), None)
    repeat = next((k for k, v in _REPEAT.items() if v is policy.idempotent), None)
    state = next((k for k, v in _STATE.items() if v == policy.state_mechanism), None)
    overlap = next((k for k, v in _OVERLAP.items() if v == policy.concurrency_behavior), None)
    if None in (writes, repeat, state, overlap):
        return None
    answers = TaskAnswers(writes=writes, repeat_safe=repeat, state=state, overlap=overlap)
    return answers if policy_from_answers(answers) == policy else None


def registration_from_answers(*, pipeline_id: str, platform: str, environment: str, connection_id: str | None,
                              task_ids: list[str], answers: Mapping[str, TaskAnswers],
                              pipeline_name: str | None = None) -> PipelineRegistration:
    """One policy per task read from the orchestrator. Every task needs an answer (which may be "dont_know");
    answers for tasks the DAG does not have are refused. healing_enabled is always False here."""
    missing = sorted(set(task_ids) - set(answers))
    unknown = sorted(set(answers) - set(task_ids))
    if missing or unknown:
        raise OnboardingError(f"answers must cover exactly the DAG's tasks (missing {missing}, unknown {unknown})")
    return PipelineRegistration(
        pipeline_id=pipeline_id, pipeline_name=pipeline_name or pipeline_id, platform=platform,
        environment=environment, healing_enabled=False, connection_id=connection_id,
        task_policies={task: policy_from_answers(answers[task]) for task in task_ids})


# --------------------------------------------------------------------------- suggested answers (SPEC Z11.3)

# Operators that only read or wait. Fixed in code; the LLM never suggests an answer, and "Two runs at once?" is never
# suggested (it depends on the target, which the operator does not show).
SQL_CHECK_OPERATORS = frozenset({"SQLCheckOperator", "SQLValueCheckOperator", "SQLIntervalCheckOperator",
                                 "SQLThresholdCheckOperator", "SQLColumnCheckOperator", "SQLTableCheckOperator"})
_READS_ONLY: dict[str, str] = {"writes": "none", "repeat_safe": "yes", "state": "none"}
UNKNOWN_ANSWERS = TaskAnswers(writes="dont_know", repeat_safe="dont_know", state="dont_know", overlap="dont_know")


def suggest_answers(class_name: str | None) -> tuple[dict[str, str], str] | None:
    """The suggested answers for a task with this operator class, and why; None when the table has no entry.
    A suggestion is never saved by itself: it counts only when a person saves the answers (Register this
    pipeline), as any answer does."""
    if not class_name or not class_name.isidentifier():
        return None
    if class_name.endswith("Sensor") or class_name in SQL_CHECK_OPERATORS or class_name == "EmptyOperator":
        return dict(_READS_ONLY), f"suggested from the operator {class_name}; confirm only if true"
    return None


def answer_defaults(saved: TaskAnswers | None, class_name: str | None) -> tuple[dict[str, str], list[str], str | None]:
    """What the import form shows for one task: the saved answers, with a suggestion filling only the fields whose
    saved answer is "dont_know" (a saved answer always wins). Returns (answers, suggested fields, reason)."""
    answers = (saved or UNKNOWN_ANSWERS).model_dump()
    suggestion = suggest_answers(class_name)
    if suggestion is None:
        return answers, [], None
    fields = [f for f, v in suggestion[0].items() if answers[f] == "dont_know"]
    for f in fields:
        answers[f] = suggestion[0][f]
    return answers, fields, (suggestion[1] if fields else None)
