"""DatabricksActionClient and the Databricks Jobs RemediationExecutor (SPEC Z3.3, Phase 3).

Both V1 actions map to one native operation, recovering the failed job run in place (IN_PLACE):
  RETRY_FAILED_TASK / RETRY_FAILED_DAG_RUN -> POST /api/2.2/jobs/runs/repair with
    run_id                 = the incident's job run
    rerun_tasks            = exactly the enumerated task keys (the failed task and its upstream_failed cascade)
    latest_repair_id       = the run's latest repair as the pre-flight read saw it (omitted before the first repair).
                             Databricks requires it on every repair after the first, so a repair made by anyone after
                             the pre-flight read cannot be repeated by this request.
    rerun_all_failed_tasks = false, rerun_dependent_tasks = false (cascade tasks are enumerated explicitly)
  No parameter is overridden: no job, notebook, python, jar, SQL or pipeline parameters are ever sent.
Field names and semantics: Databricks SDK for Python (JobsAPI.repair_run): "The run must be running or terminated; on
a running run, only finished tasks can be repaired."

The write client admits exactly these requests, as the write identity; a request hook refuses anything else before
it leaves the process:
  GET  /api/2.2/jobs/runs/get                 the pre-flight listing (the run's own state, read as the write identity)
  GET  /api/2.0/preview/scim/v2/Me            write-access check: who the write identity is
  GET  /api/2.0/permissions/jobs/<job id>     write-access check: its permission on the onboarded job
  POST /api/2.2/jobs/runs/repair              the single mutating call

Databricks has no no-change preview of a repair. Before the repair, the executor reads the run as the write
identity: the run must belong to the plan's job and be failed, and the failed and upstream_failed task runs must
equal the approved enumerated set exactly (same task keys, same try numbers). Otherwise nothing is repaired. A 401 or
403 on that read means the write credentials were refused (SPEC B5).

Never auto-retries. Transport failures are classified: never sent (connection refused) vs. ambiguous (timeout or
drop after sending, 5xx, unparseable response); ambiguous outcomes are reported and never resent.
"""

import re
from typing import Annotated, Any, Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from actions.airflow_actions import WriteAccessResult
from adapters.base.interfaces import DispatchOutcome, RemediationExecutor
from adapters.databricks.schemas import RunState, orchestration_state
from core.logging_setup import get_logger
from core.models.base import TASK_ID_PATTERN
from core.models.enums import ActionCapability, ExecutionMode, RemediationClass
from core.models.remediation import RemediationPlan

_log = get_logger(__name__)

RUN_GET_PATH = "/api/2.2/jobs/runs/get"
REPAIR_PATH = "/api/2.2/jobs/runs/repair"
ME_PATH = "/api/2.0/preview/scim/v2/Me"
_PERMISSIONS_PATH = re.compile(r"^/api/2\.0/permissions/jobs/[1-9][0-9]{0,18}$")
# Job permission levels that allow repairing a run: CAN MANAGE RUN ("can trigger and cancel job runs") and the
# levels that include it (Databricks docs, jobs access control).
REPAIR_LEVELS = frozenset({"CAN_MANAGE_RUN", "CAN_MANAGE", "IS_OWNER"})
_CLEARABLE = frozenset({"failed", "upstream_failed"})


class ActionClientViolation(RuntimeError):
    """A request other than the permitted ones was attempted."""


class RepairNotSentError(RuntimeError):
    """The request certainly never reached Databricks (e.g. connection refused). Nothing changed."""


class RepairAmbiguousError(RuntimeError):
    """The request may have been applied; the outcome is unknown. Never resend."""


class RepairRejectedError(RuntimeError):
    """Databricks answered with a 4xx: the request was refused and not applied."""

    def __init__(self, status: int, detail: str) -> None:
        super().__init__(f"Databricks rejected the request ({status}): {detail}")
        self.status = status


def _enforce(request: httpx.Request) -> None:
    path = request.url.path
    allowed = ((request.method == "POST" and path == REPAIR_PATH)
               or (request.method == "GET" and (path in (RUN_GET_PATH, ME_PATH) or _PERMISSIONS_PATH.match(path))))
    if not allowed:
        raise ActionClientViolation(f"action client refused {request.method} {path}")


class RepairRunBody(BaseModel):
    """The runs/repair request body. Every expansion flag is pinned to the safe value; no parameter override field
    exists, and extra fields are refused."""

    model_config = ConfigDict(extra="forbid")

    run_id: int = Field(gt=0)
    rerun_tasks: list[Annotated[str, Field(pattern=TASK_ID_PATTERN, max_length=100)]] = Field(min_length=1)
    latest_repair_id: int | None = Field(default=None, gt=0)
    rerun_all_failed_tasks: Literal[False] = False
    rerun_dependent_tasks: Literal[False] = False

    def payload(self) -> dict[str, Any]:
        body = self.model_dump()
        if body["latest_repair_id"] is None:
            del body["latest_repair_id"]  # first repair of the run: Databricks does not require it
        return body


def _orchestration_state(task_or_run: dict[str, Any]) -> str:
    """Same mapping as the read adapter (adapters.databricks.schemas), applied to the raw pre-flight read."""
    try:
        return orchestration_state(RunState.model_validate(task_or_run.get("state") or {}))
    except ValidationError:
        return "unknown"


class DatabricksActionClient:
    """The only mutating Databricks client. Constructed only inside actions/ (architecture test)."""

    def __init__(self, http: httpx.Client) -> None:
        hooks = dict(http.event_hooks)
        hooks["request"] = [*hooks.get("request", []), _enforce]
        http.event_hooks = hooks
        self._http = http

    def _read(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        try:
            response = self._http.get(path, params=params, headers={"Accept": "application/json"})
        except ActionClientViolation:
            raise
        except httpx.TransportError as exc:
            raise RepairNotSentError(f"Databricks unreachable: {type(exc).__name__}") from exc
        if response.status_code >= 500 or response.status_code == 429:
            raise RepairNotSentError(f"Databricks returned {response.status_code} to a read")
        if response.status_code != 200:
            raise RepairRejectedError(response.status_code, "read refused")
        try:
            data = response.json()
        except ValueError as exc:
            raise RepairNotSentError("unparseable response to a read") from exc
        if not isinstance(data, dict):
            raise RepairNotSentError("unexpected response to a read")
        return data

    def get_run(self, run_id: int) -> dict[str, Any]:
        """The run as the write identity sees it (first page of task runs; more than 100 tasks is refused)."""
        data = self._read(RUN_GET_PATH, {"run_id": int(run_id)})
        if data.get("next_page_token"):
            raise RepairNotSentError("the run has more than 100 task runs; not supported for repair")
        return data

    def me(self) -> dict[str, Any]:
        return self._read(ME_PATH, {"attributes": "userName,groups"})

    def job_permissions(self, job_id: int) -> dict[str, Any]:
        return self._read(f"/api/2.0/permissions/jobs/{int(job_id)}")

    def repair(self, body: RepairRunBody) -> int:
        """The single mutating call. Never retried. Returns Databricks' repair id."""
        try:
            response = self._http.post(REPAIR_PATH, json=body.payload())
        except ActionClientViolation:
            raise
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
            raise RepairNotSentError(f"Databricks unreachable, request not sent: {type(exc).__name__}") from exc
        except httpx.TransportError as exc:
            raise RepairAmbiguousError(f"outcome unknown after sending: {type(exc).__name__}") from exc
        if response.status_code >= 500:
            raise RepairAmbiguousError(f"Databricks returned {response.status_code}; the repair may have been applied")
        if response.status_code != 200:
            raise RepairRejectedError(response.status_code, _error_code(response))
        try:
            repair_id = response.json().get("repair_id")
        except (ValueError, AttributeError) as exc:
            raise RepairAmbiguousError("unparseable response to the repair request") from exc
        if isinstance(repair_id, bool) or not isinstance(repair_id, int):
            raise RepairAmbiguousError("the repair response carries no repair id")
        return repair_id

    def close(self) -> None:
        self._http.close()


def _error_code(response: httpx.Response) -> str:
    """Databricks' error_code only (a fixed vocabulary such as INVALID_PARAMETER_VALUE), never its message text."""
    try:
        code = response.json().get("error_code")
    except (ValueError, AttributeError):
        return "no error code"
    return code if isinstance(code, str) and re.fullmatch(r"[A-Z_]{1,64}", code) else "no error code"


def _latest_repair_id(run: dict[str, Any]) -> int | None:
    ids = [item.get("id") for item in run.get("repair_history") or []
           if isinstance(item, dict) and item.get("type") == "REPAIR" and isinstance(item.get("id"), int)]
    return max(ids) if ids else None


def preflight_listing(run: dict[str, Any]) -> list[dict[str, Any]]:
    """The failed and upstream_failed task runs of the run: what a repair of exactly these tasks would touch."""
    out = []
    for task in run.get("tasks") or []:
        if not isinstance(task, dict):
            continue
        state = _orchestration_state(task)
        if state in _CLEARABLE:
            attempt = task.get("attempt_number")
            out.append({"task_id": task.get("task_key"), "state": state,
                        "try_number": attempt + 1 if isinstance(attempt, int) and not isinstance(attempt, bool)
                        else None, "task_run_id": task.get("run_id")})
    return out


class DatabricksRemediationExecutor(RemediationExecutor):
    platform = "databricks"

    def __init__(self, client: DatabricksActionClient) -> None:
        self._client = client

    def action_capabilities(self) -> frozenset[ActionCapability]:
        return frozenset({ActionCapability.RETRY_FAILED_TASK, ActionCapability.RETRY_FAILED_DAG_RUN})

    @staticmethod
    def _matches(plan: RemediationPlan, listing: list[dict[str, Any]]) -> bool:
        approved = sorted((t.task_id, t.try_number) for t in plan.task_instances_to_clear)
        return sorted((str(t["task_id"]), t["try_number"]) for t in listing) == approved

    def dispatch(self, plan: RemediationPlan) -> DispatchOutcome:
        if (plan.remediation_class is not RemediationClass.AUTOMATABLE or plan.target is None
                or plan.action_type is None or not plan.task_instances_to_clear):
            return DispatchOutcome(accepted=False, sent=False, detail="plan is not executable")
        if plan.execution_mode is not ExecutionMode.LIVE:
            return DispatchOutcome(accepted=False, sent=False, detail="DRY_RUN plans are never dispatched")
        try:
            job_id, run_id = int(plan.target.dag_id), int(plan.target.dag_run_id)
        except ValueError:
            return DispatchOutcome(accepted=False, sent=False, detail="the plan's job or run id is not numeric")

        # 1. Pre-flight: the run as the write identity sees it must still be exactly the approved one.
        try:
            run = self._client.get_run(run_id)
        except RepairRejectedError as exc:
            if exc.status in (401, 403):  # SPEC B5: expired, wrong or under-privileged write credentials
                return DispatchOutcome(accepted=False, sent=False, credentials_rejected=exc.status,
                                       detail=f"write credentials rejected by Databricks ({exc.status}); "
                                              "nothing repaired")
            return DispatchOutcome(accepted=False, sent=False, detail=f"pre-flight read failed; nothing repaired: {exc}")
        except RepairNotSentError as exc:
            return DispatchOutcome(accepted=False, sent=False, detail=f"pre-flight read failed; nothing repaired: {exc}")
        listing = preflight_listing(run)
        if run.get("job_id") != job_id or _orchestration_state(run) != "failed":
            return DispatchOutcome(accepted=False, sent=False, preflight=listing, listing_matches_plan=False,
                                   detail="the run no longer belongs to the plan's job or is no longer failed; "
                                          "nothing repaired")
        if not self._matches(plan, listing):
            _log.warning("repair_listing_mismatch", extra={"remediation_id": plan.remediation_id})
            return DispatchOutcome(accepted=False, sent=False, preflight=listing, listing_matches_plan=False,
                                   detail="the run's failed task runs differ from the approved enumerated set; "
                                          "nothing repaired")

        # 2. The single mutating call. Never retried.
        try:
            body = RepairRunBody(run_id=run_id, rerun_tasks=sorted({t.task_id for t in plan.task_instances_to_clear}),
                                 latest_repair_id=_latest_repair_id(run))
        except ValidationError:
            return DispatchOutcome(accepted=False, sent=False, preflight=listing, detail="repair request invalid")
        try:
            repair_id = self._client.repair(body)
        except RepairNotSentError as exc:
            return DispatchOutcome(accepted=False, sent=False, preflight=listing, detail=str(exc))
        except RepairRejectedError as exc:
            return DispatchOutcome(accepted=False, preflight=listing, detail=str(exc))
        except RepairAmbiguousError as exc:
            return DispatchOutcome(accepted=False, ambiguous=True, preflight=listing, detail=str(exc))
        return DispatchOutcome(accepted=True, cleared=plan.task_instances_to_clear, preflight=listing,
                               listing_matches_plan=True,
                               detail=f"repair {repair_id} started for {len(body.rerun_tasks)} task(s)",
                               raw_response={"repair_id": repair_id, "request": body.payload()})


def _holds_repair_level(acl: list[Any], user_name: str | None, groups: set[str]) -> bool:
    for entry in acl:
        if not isinstance(entry, dict):
            continue
        who_matches = ((user_name is not None and user_name in (entry.get("user_name"),
                                                                entry.get("service_principal_name")))
                       or entry.get("group_name") in groups)
        levels = {p.get("permission_level") for p in entry.get("all_permissions") or [] if isinstance(p, dict)}
        if who_matches and levels & REPAIR_LEVELS:
            return True
    return False


def check_write_access(http: httpx.Client, job_id: str) -> WriteAccessResult:
    """SPEC Z3.2 write-access check for Databricks, which has no no-change preview of a repair: as the write
    identity, read who it is (SCIM Me) and the onboarded job's permissions, and verify it holds CAN MANAGE RUN or a
    level that includes it. Read-only; nothing in Databricks changes. 401 = refused; a permission record the write
    identity may not read, or any other failure = not verified (then nothing on the connection can be approved)."""
    where = {"dag_id": job_id}
    try:
        client = DatabricksActionClient(http)
        me = client.me()
        acl = client.job_permissions(int(job_id)).get("access_control_list") or []
    except RepairRejectedError as exc:
        if exc.status == 401:
            return WriteAccessResult(status="refused", detail="Databricks rejected the write credentials (401)",
                                     **where)
        if exc.status == 403:
            return WriteAccessResult(status="not_verified", detail=(
                "the write identity may not read the job's permissions (403), so its permission to repair runs "
                "cannot be checked"), **where)
        return WriteAccessResult(status="not_verified", detail=f"Databricks answered {exc.status} to the check",
                                 **where)
    except RepairNotSentError:
        return WriteAccessResult(status="not_verified", detail="Databricks unreachable; nothing was checked", **where)
    except ValueError as exc:
        return WriteAccessResult(status="not_verified", detail=f"the check could not be made: {exc}", **where)
    user_name = me.get("userName") if isinstance(me.get("userName"), str) else None
    groups = {g.get("display") for g in me.get("groups") or [] if isinstance(g, dict) and g.get("display")}
    if _holds_repair_level(acl if isinstance(acl, list) else [], user_name, groups):
        return WriteAccessResult(status="verified", detail=(
            "the write identity may repair runs of this job (CAN MANAGE RUN or higher, read from the job's "
            "permissions; nothing changed)"), **where)
    return WriteAccessResult(status="refused", detail=(
        "the write identity holds no permission to repair runs of this job (needs CAN MANAGE RUN)"), **where)


def build_databricks_executor(http: httpx.Client) -> DatabricksRemediationExecutor:
    """Factory used by the platform driver: the action client is constructed only here."""
    return DatabricksRemediationExecutor(DatabricksActionClient(http))

