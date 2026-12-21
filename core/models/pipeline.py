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
    # The Airflow connection (Connect a platform page) whose read client investigates this pipeline.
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


def strictest_registration(diagnosed: PipelineRegistration,
                           current: PipelineRegistration | None) -> PipelineRegistration:
    """What approval, policy and live re-validation may rely on: the registration the incident was diagnosed under
    AND the one saved now must both allow it (Rule 6, L5-L7, L11). Healing is on only if on in both; allowed actions
    and approvers are those listed in both; the riskier environment counts; a task whose policy differs counts as
    unknown (so rerun safety is UNKNOWN): it differs when any of the seven F1 digest fields differs, nothing else;
    a declared upstream dependency counts only if declared both times. A pipeline no longer registered counts as
    healing off with nobody listed and nothing allowed. The connection stays as diagnosed."""
    if current is None:
        return diagnosed.model_copy(update={"healing_enabled": False, "allowed_actions": [], "approver_ids": []})
    policies = {t: p if _same_policy(p, current.policy_for(t)) else UNKNOWN_POLICY
                for t, p in diagnosed.task_policies.items()}
    for t in current.task_policies:
        if t not in policies and not _same_policy(diagnosed.policy_for(t), current.policy_for(t)):
            policies[t] = UNKNOWN_POLICY
    same_default = (diagnosed.default_policy is None and current.default_policy is None) or (
        diagnosed.default_policy is not None and current.default_policy is not None
        and _same_policy(diagnosed.default_policy, current.default_policy))
    upstream = {t: kept for t, deps in diagnosed.upstream_dependencies.items()
                if (kept := [d for d in deps if d in current.declared_upstream(t)])}
    return diagnosed.model_copy(update={
        "healing_enabled": diagnosed.healing_enabled and current.healing_enabled,
        "allowed_actions": [a for a in diagnosed.allowed_actions if a in current.allowed_actions],
        "approver_ids": [p for p in diagnosed.approver_ids if p in current.approver_ids],
        "environment": diagnosed.environment if _risk_rank(diagnosed.environment) >= _risk_rank(current.environment)
        else current.environment,
        "task_policies": policies,
        "default_policy": diagnosed.default_policy if same_default else None,
        "upstream_dependencies": upstream,
    })


def changed_policy_tasks(diagnosed: PipelineRegistration, current: PipelineRegistration) -> list[str]:
    """Tasks whose safety-relevant policy (the seven F1 digest fields) differs between the two registrations."""
    return sorted(t for t in set(diagnosed.task_policies) | set(current.task_policies)
                  if not _same_policy(diagnosed.policy_for(t), current.policy_for(t)))


def registration_changes(diagnosed: PipelineRegistration, current: PipelineRegistration | None) -> list[str]:
    """Plain-language reasons the diagnosis-time settings stop this incident's plan, for the person (display only)."""
    rediagnose = "turning it on now does not apply to this incident; diagnose again"
    if current is None:
        return [f"pipeline {diagnosed.pipeline_id} is no longer registered"]
    out: list[str] = []
    if current.healing_enabled and not diagnosed.healing_enabled:
        out.append(f"healing was off for pipeline {diagnosed.pipeline_id} when this incident was diagnosed; "
                   f"{rediagnose}")
    missing = [a.value for a in current.allowed_actions if a not in diagnosed.allowed_actions]
    if missing:
        out.append(f"{', '.join(missing)} was not allowed when this incident was diagnosed; {rediagnose}")
    changed = changed_policy_tasks(diagnosed, current)
    if changed:
        out.append(f"the policy of task(s) {', '.join(changed)} changed after the diagnosis, so their rerun safety "
                   "counts as unknown; diagnose again")
    if (diagnosed.default_policy is None) != (current.default_policy is None) or (
            diagnosed.default_policy is not None and current.default_policy is not None
            and not _same_policy(diagnosed.default_policy, current.default_policy)):
        out.append("the default task policy changed after the diagnosis; diagnose again")
    added = sorted({t for t, deps in current.upstream_dependencies.items()
                    if any(d not in diagnosed.declared_upstream(t) for d in deps)})
    if added:
        out.append(f"upstream dependencies of task(s) {', '.join(added)} were declared after the diagnosis, so they "
                   "were not read for it; diagnose again")
    return out


def registration_narrowed(diagnosed: PipelineRegistration, current: PipelineRegistration | None) -> list[str]:
    """Plain-language list of what was narrowed since the diagnosis (for audit and block reasons)."""
    if current is None:
        return [f"pipeline {diagnosed.pipeline_id} is no longer registered"]
    out: list[str] = []
    if diagnosed.healing_enabled and not current.healing_enabled:
        out.append(f"healing was turned off for pipeline {diagnosed.pipeline_id}")
    removed = [a.value for a in diagnosed.allowed_actions if a not in current.allowed_actions]
    if removed:
        out.append(f"{', '.join(removed)} is no longer allowed")
    gone = [p for p in diagnosed.approver_ids if p not in current.approver_ids]
    if gone:
        out.append(f"approver(s) {', '.join(gone)} removed")
    if _risk_rank(current.environment) > _risk_rank(diagnosed.environment):
        out.append(f"environment changed from {diagnosed.environment!r} to {current.environment!r} (higher risk)")
    undeclared = sorted({t for t, deps in diagnosed.upstream_dependencies.items()
                         if any(d not in current.declared_upstream(t) for d in deps)})
    if undeclared:
        out.append(f"upstream dependencies of task(s) {', '.join(undeclared)} are no longer declared")
    return out


def registration_stale(diagnosed: PipelineRegistration, current: PipelineRegistration | None) -> bool:
    """True when an unexecuted plan diagnosed under ``diagnosed`` should be voided now: something it relies on was
    narrowed, or something it could not use was turned on. Adding an approver alone is not stale (others remain)."""
    return strictest_registration(diagnosed, current) != diagnosed or bool(registration_changes(diagnosed, current))


def _same_policy(a: TaskExecutionPolicy, b: TaskExecutionPolicy) -> bool:
    """Equal on exactly the F1 digest fields. Imported here: core.safety.declaration imports core.models."""
    from core.safety.declaration import policy_digest

    return policy_digest(a) == policy_digest(b)


def _risk_rank(environment: str | None) -> int:
    """Production (or blank) raises plan risk. Imported here: core.remediation.risk imports core.models."""
    from core.remediation.risk import is_production

    return 1 if is_production(environment) else 0
