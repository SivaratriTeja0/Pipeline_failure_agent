"""Pipeline registration: environment, healing switches, approvers and task execution policies."""

from pydantic import Field, field_validator, model_validator

from core.models.base import PIPELINE_ID_PATTERN, TASK_ID_PATTERN, TASK_ID_RE, StrictModel
from core.models.enums import ActionType, StateMechanism, TaskType, WriteMode
from core.models.policy import TaskExecutionPolicy

UNKNOWN_POLICY = TaskExecutionPolicy(
    task_type=TaskType.APPEND, write_mode=WriteMode.UNKNOWN, idempotent=None,
    state_mechanism=StateMechanism.UNKNOWN,
)


MAX_DECLARED_PER_TASK = 10


class DeclaredDependency(StrictModel):
    """An upstream dependency the pipeline owner declares for one task (Phase 2.6, SPEC L1): another DAG, or one
    task in it, that must succeed for the same date before the task can. Only declared dependencies are ever read,
    and only they can be DIRECT cause-cleared evidence."""

    dag_id: str = Field(pattern=PIPELINE_ID_PATTERN)
    task_id: str | None = Field(default=None, pattern=TASK_ID_PATTERN)


class PipelineRegistration(StrictModel):
    pipeline_id: str = Field(pattern=PIPELINE_ID_PATTERN)
    pipeline_name: str | None = None
    platform: str
    environment: str | None = None
    healing_enabled: bool = False
    allowed_actions: list[ActionType] = Field(default_factory=list)
    approver_ids: list[str] = Field(default_factory=list)
    task_policies: dict[str, TaskExecutionPolicy] = Field(default_factory=dict)
    default_policy: TaskExecutionPolicy | None = None
    # The Airflow connection (Connect Airflow page) whose read client investigates this pipeline.
    # None = the server-wide AIRFLOW_* configuration (or FAKE AIRFLOW in DEMO MODE).
    connection_id: str | None = Field(default=None, pattern=r"^conn-[a-f0-9]{12}$")
    # task_id -> the other DAGs (or tasks in them) it waits for. Upstream tasks in the DAG's own graph are read from
    # the platform and need no declaration.
    upstream_dependencies: dict[str, list[DeclaredDependency]] = Field(default_factory=dict)

    @field_validator("upstream_dependencies")
    @classmethod
    def _declared_tasks(cls, value: dict[str, list[DeclaredDependency]]) -> dict[str, list[DeclaredDependency]]:
        for task_id, deps in value.items():
            if not TASK_ID_RE.match(task_id):
                raise ValueError(f"upstream_dependencies: {task_id!r} is not a valid task id")
            if len(deps) > MAX_DECLARED_PER_TASK:
                raise ValueError(f"upstream_dependencies: task {task_id} declares {len(deps)}; at most "
                                 f"{MAX_DECLARED_PER_TASK} per task")
        return value

    @model_validator(mode="after")
    def _not_own_dag(self) -> "PipelineRegistration":
        for task_id, deps in self.upstream_dependencies.items():
            if any(d.dag_id == self.pipeline_id for d in deps):
                raise ValueError(f"upstream_dependencies: task {task_id} names its own DAG {self.pipeline_id}; "
                                 "upstream tasks in the DAG's own graph are read from the platform, not declared")
        return self

    def declared_upstream(self, task_id: str | None) -> list[DeclaredDependency]:
        return list(self.upstream_dependencies.get(task_id, [])) if task_id is not None else []

    def policy_for(self, task_id: str | None) -> TaskExecutionPolicy:
        """The registered policy for a task. Unregistered tasks get an all-unknown policy."""
        if task_id is not None and task_id in self.task_policies:
            return self.task_policies[task_id]
        return self.default_policy or UNKNOWN_POLICY
