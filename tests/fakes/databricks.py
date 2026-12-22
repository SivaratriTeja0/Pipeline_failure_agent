"""A simulated Databricks workspace for tests (httpx.MockTransport): Jobs API 2.2 reads, runs/repair, SCIM Me and job
permissions. Response shapes follow the Jobs API 2.2 reference and the Databricks SDK for Python; they are written
from the documentation, NOT recorded from a real workspace (the recorded contract tests come from the owner's sandbox,
SPEC Z3.1). Every request is logged so tests can assert exactly what was sent.

The default scenario is the Phase 3 hero: job 9001 ``triage_dbx_job`` with
  extract -> transform -> load_gold -> publish_summary, and check_reachable (run_if AT_LEAST_ONE_FAILED on load_gold);
run 5001 failed: load_gold failed on its first attempt with a connection reset, publish_summary is upstream_failed,
check_reachable succeeded after the failure on the same (serverless) compute.
"""

import json
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs

import httpx

JOB_ID = 9001
RUN_ID = 5001
BASE = "https://dbc-test.cloud.databricks.com"
# 20 minutes before the tests' clock (DEMO_NOW, 2026-10-09T00:30Z), in epoch milliseconds
T0 = int(datetime(2026, 10, 9, 0, 10, tzinfo=UTC).timestamp() * 1000)
MIN = 60_000

TRACE = ("\x1b[0;31m---------------------------------------------------------------------------\x1b[0m\n"
         "Traceback (most recent call last):\n"
         '  File "<command-1>", line 12, in load\n'
         "ConnectionResetError: [Errno 104] Connection reset by peer\n"
         "[triage] target_write=none_confirmed failure_stage=pre_write\n")


def task(key: str, run_id: int, result: str | None, *, attempt: int = 0, start: int, end: int,
         depends: tuple[str, ...] = (), life: str = "TERMINATED", run_if: str | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"task_key": key, "run_id": run_id, "attempt_number": attempt,
                           "state": {"life_cycle_state": life, **({"result_state": result} if result else {})},
                           "start_time": start, "end_time": end, "depends_on": [{"task_key": d} for d in depends],
                           "notebook_task": {"notebook_path": "/Shared/triage_demo/triage_demo_etl"}}
    if run_if:
        out["run_if"] = run_if
    return out


def hero_run() -> dict[str, Any]:
    return {
        "job_id": JOB_ID, "run_id": RUN_ID, "run_name": "triage_dbx_job", "run_type": "JOB_RUN", "trigger": "ONE_TIME",
        "state": {"life_cycle_state": "TERMINATED", "result_state": "FAILED"},
        "status": {"state": "TERMINATED", "termination_details": {"code": "RUN_EXECUTION_ERROR", "type": "CLIENT_ERROR"}},
        "start_time": T0, "end_time": T0 + 9 * MIN,
        "tasks": [
            task("extract", 6001, "SUCCESS", start=T0, end=T0 + 2 * MIN),
            task("transform", 6002, "SUCCESS", start=T0 + 2 * MIN, end=T0 + 4 * MIN, depends=("extract",)),
            task("load_gold", 6003, "FAILED", start=T0 + 4 * MIN, end=T0 + 5 * MIN, depends=("transform",)),
            task("publish_summary", 6004, "UPSTREAM_FAILED", start=0, end=0, depends=("load_gold",)),
            task("check_reachable", 6005, "SUCCESS", start=T0 + 6 * MIN, end=T0 + 7 * MIN, depends=("load_gold",),
                 run_if="AT_LEAST_ONE_FAILED"),
        ],
        "repair_history": [{"type": "ORIGINAL", "task_run_ids": [6001, 6002, 6003, 6004, 6005],
                            "start_time": T0, "end_time": T0 + 9 * MIN}],
    }


def hero_job() -> dict[str, Any]:
    return {"job_id": JOB_ID, "settings": {
        "name": "triage_dbx_job", "max_concurrent_runs": 1,
        "tasks": [
            {"task_key": "extract", "notebook_task": {"notebook_path": "/x"}},
            {"task_key": "transform", "depends_on": [{"task_key": "extract"}], "notebook_task": {"notebook_path": "/x"}},
            {"task_key": "load_gold", "depends_on": [{"task_key": "transform"}],
             "notebook_task": {"notebook_path": "/x"}, "max_retries": 0},
            {"task_key": "publish_summary", "depends_on": [{"task_key": "load_gold"}],
             "notebook_task": {"notebook_path": "/x"}},
            {"task_key": "check_reachable", "depends_on": [{"task_key": "load_gold"}], "run_if": "AT_LEAST_ONE_FAILED",
             "notebook_task": {"notebook_path": "/x"}},
        ]}}


class FakeDatabricks:
    def __init__(self) -> None:
        self.jobs: dict[int, dict[str, Any]] = {JOB_ID: hero_job()}
        self.runs: dict[int, dict[str, Any]] = {RUN_ID: hero_run()}
        self.outputs: dict[int, dict[str, Any]] = {
            6003: {"error": "ConnectionResetError: [Errno 104] Connection reset by peer", "error_trace": TRACE}}
        self.me = {"id": "111", "userName": "triage-writer@example.com", "groups": [{"display": "users"}]}
        self.permissions: dict[int, dict[str, Any]] = {JOB_ID: {"object_id": f"/jobs/{JOB_ID}", "object_type": "job",
            "access_control_list": [
                {"user_name": "triage-writer@example.com",
                 "all_permissions": [{"permission_level": "CAN_MANAGE_RUN", "inherited": False}]},
                {"group_name": "admins", "all_permissions": [{"permission_level": "CAN_MANAGE", "inherited": True}]}]}}
        self.requests: list[httpx.Request] = []
        self.status_override: dict[tuple[str, str], int] = {}
        self.raise_on: dict[tuple[str, str], Exception] = {}
        self.next_repair_id = 7001
        self.repair_bodies: list[dict[str, Any]] = []
        # None: repaired task runs stay pending; True/False: they end at once in success / load_gold failing again
        self.auto_finish: bool | None = None

    # ------------------------------------------------------------------ transport

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def client(self, **kw: Any) -> httpx.Client:
        return httpx.Client(base_url=BASE, transport=self.transport(), **kw)

    @property
    def mutating(self) -> list[httpx.Request]:
        return [r for r in self.requests if r.method != "GET"]

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        key = (request.method, request.url.path)
        if key in self.raise_on:
            raise self.raise_on[key]
        if key in self.status_override:
            return httpx.Response(self.status_override[key], json={"error_code": "PERMISSION_DENIED",
                                                                   "message": "secret detail"})
        q = {k: v[0] for k, v in parse_qs(request.url.query.decode()).items()}
        path = request.url.path
        if request.method == "GET" and path == "/api/2.2/jobs/list":
            jobs = [deepcopy(j) for j in self.jobs.values()]
            return httpx.Response(200, json={"jobs": jobs[: int(q.get("limit", 20))], "has_more": False})
        if request.method == "GET" and path == "/api/2.2/jobs/get":
            job = self.jobs.get(int(q["job_id"]))
            return httpx.Response(200, json=deepcopy(job)) if job else _missing()
        if request.method == "GET" and path == "/api/2.2/jobs/runs/get":
            run = self.runs.get(int(q["run_id"]))
            return httpx.Response(200, json=deepcopy(run)) if run else _missing()
        if request.method == "GET" and path == "/api/2.2/jobs/runs/list":
            return httpx.Response(200, json={"runs": self._list_runs(q), "has_more": False})
        if request.method == "GET" and path == "/api/2.2/jobs/runs/get-output":
            out = self.outputs.get(int(q["run_id"]))
            return httpx.Response(200, json=deepcopy(out)) if out is not None else httpx.Response(
                400, json={"error_code": "INVALID_PARAMETER_VALUE"})
        if request.method == "GET" and path == "/api/2.0/preview/scim/v2/Me":
            return httpx.Response(200, json=self.me)
        if request.method == "GET" and path.startswith("/api/2.0/permissions/jobs/"):
            perms = self.permissions.get(int(path.rsplit("/", 1)[1]))
            return httpx.Response(200, json=perms) if perms else _missing()
        if request.method == "POST" and path == "/api/2.2/jobs/runs/repair":
            body = json.loads(request.content)
            self.repair_bodies.append(body)
            return self._repair(body)
        return _missing()

    def _list_runs(self, q: dict[str, str]) -> list[dict[str, Any]]:
        runs = sorted(self.runs.values(), key=lambda r: r.get("start_time") or 0, reverse=True)
        if "job_id" in q:
            runs = [r for r in runs if r["job_id"] == int(q["job_id"])]
        if q.get("active_only") == "true":
            runs = [r for r in runs if r["state"].get("life_cycle_state") in ("RUNNING", "PENDING", "QUEUED")]
        if q.get("completed_only") == "true":
            runs = [r for r in runs if r["state"].get("life_cycle_state") == "TERMINATED"]
        if "start_time_from" in q:
            runs = [r for r in runs if (r.get("start_time") or 0) >= int(q["start_time_from"])]
        out = []
        for r in runs[: int(q.get("limit", 20))]:
            item = deepcopy(r)
            if q.get("expand_tasks") != "true":
                item.pop("tasks", None)
            item.pop("repair_history", None)
            out.append(item)
        return out

    def _repair(self, body: dict[str, Any]) -> httpx.Response:
        run = self.runs.get(body.get("run_id"))
        if run is None:
            return _missing()
        repairs = [h["id"] for h in run["repair_history"] if h.get("type") == "REPAIR"]
        if repairs and body.get("latest_repair_id") != max(repairs):
            return httpx.Response(400, json={"error_code": "INVALID_PARAMETER_VALUE"})
        repair_id = self.next_repair_id
        self.next_repair_id += 1
        new_ids = []
        for t in run["tasks"]:
            if t["task_key"] in body["rerun_tasks"]:
                t["run_id"] += 100
                t["attempt_number"] += 1
                t["state"] = {"life_cycle_state": "PENDING"}
                new_ids.append(t["run_id"])
        run["state"] = {"life_cycle_state": "RUNNING"}
        run["repair_history"].append({"type": "REPAIR", "id": repair_id, "task_run_ids": new_ids})
        if self.auto_finish is not None:
            self.finish_repair(success=self.auto_finish)
        return httpx.Response(200, json={"repair_id": repair_id})

    # ------------------------------------------------------------------ scenario helpers

    def finish_repair(self, *, success: bool = True) -> None:
        """The repaired task runs end: success, or the repaired load_gold fails again."""
        run = self.runs[RUN_ID]
        for t in run["tasks"]:
            if t["state"].get("life_cycle_state") == "PENDING":
                ok = success or t["task_key"] != "load_gold"
                t["state"] = {"life_cycle_state": "TERMINATED",
                              "result_state": "SUCCESS" if ok else ("FAILED" if t["task_key"] == "load_gold"
                                                                    else "UPSTREAM_FAILED")}
        run["state"] = {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS" if success else "FAILED"}

    def add_run(self, run_id: int, result: str, *, start: int, life: str = "TERMINATED",
                tasks: list[dict[str, Any]] | None = None) -> None:
        self.runs[run_id] = {"job_id": JOB_ID, "run_id": run_id, "run_name": "triage_dbx_job", "trigger": "ONE_TIME",
                             "state": {"life_cycle_state": life, **({"result_state": result} if result else {})},
                             "start_time": start, "end_time": 0 if life != "TERMINATED" else start + 5 * MIN,
                             "tasks": tasks or [], "repair_history": []}


def _missing() -> httpx.Response:
    return httpx.Response(404, json={"error_code": "RESOURCE_DOES_NOT_EXIST"})
