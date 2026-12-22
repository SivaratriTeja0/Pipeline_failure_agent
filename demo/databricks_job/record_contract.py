"""Record Databricks Jobs API responses from the owner's sandbox for the contract tests (SPEC J, Z3.1). GET ONLY.

Usage (PowerShell; the tokens are read from the environment and never printed, logged or saved):
    $env:DATABRICKS_HOST = "https://<workspace host>"
    $env:DATABRICKS_READ_TOKEN = "<read identity's personal access token>"
    $env:DATABRICKS_WRITE_TOKEN = "<write identity's personal access token>"   # optional, see below
    .venv\\Scripts\\python.exe -I demo\\databricks_job\\record_contract.py <job id> <failed run id>

As the READ identity it records: jobs/list (limit 1), jobs/get, runs/list for the job, runs/get of the failed run,
runs/get-output of each failed task run, and runs/list across all jobs (limit 1).
As the WRITE identity, when DATABRICKS_WRITE_TOKEN is set, it records only: SCIM Me and the job's permissions (GET).
That answers an open question of Phase 3: whether an identity holding only CAN MANAGE RUN may read the job's
permissions, which the agent's write-access check needs (actions/databricks_actions.check_write_access).

Every request is GET: a request hook refuses anything else before it is sent. Nothing in the workspace changes.
Before saving, user names, e-mail addresses, display names, the workspace host and ids that look like people's are
replaced with fixed placeholders. The files go to tests/contract/recorded/databricks/; read them before committing.
"""

import json
import os
import re
import sys
from pathlib import Path
from typing import Any

import httpx

OUT = Path(__file__).resolve().parents[2] / "tests" / "contract" / "recorded" / "databricks"
_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PEOPLE_KEYS = {"creator_user_name", "run_as_user_name", "user_name", "userName", "display_name", "displayName",
                "service_principal_name", "value", "$ref", "givenName", "familyName", "externalId"}


def _refuse_non_get(request: httpx.Request) -> None:
    if request.method != "GET":
        raise RuntimeError(f"refused {request.method} {request.url.path}: this recorder sends GET only")


def _client(host: str, token: str) -> httpx.Client:
    return httpx.Client(base_url=host, headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                        timeout=30, follow_redirects=False, event_hooks={"request": [_refuse_non_get]})


def redact(value: Any, host: str, key: str | None = None) -> Any:
    if isinstance(value, dict):
        return {k: redact(v, host, k) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v, host, key) for v in value]
    if isinstance(value, str):
        if key in _PEOPLE_KEYS:
            return "<redacted>"
        text = value.replace(host, "https://<workspace>")
        return _EMAIL.sub("<email>", text)
    return value


def record(client: httpx.Client, host: str, name: str, path: str, params: dict[str, Any] | None = None) -> Any:
    response = client.get(path, params=params)
    body: Any
    try:
        body = response.json()
    except ValueError:
        body = {"_not_json": True}
    OUT.mkdir(parents=True, exist_ok=True)
    saved = {"request": {"method": "GET", "path": path, "params": params or {}},
             "status": response.status_code, "body": redact(body, host)}
    (OUT / f"{name}.json").write_text(json.dumps(saved, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"{name}: GET {path} -> {response.status_code}")
    return body if response.status_code == 200 else None


def main(job_id: int, run_id: int) -> None:
    host = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
    read_token = os.environ.get("DATABRICKS_READ_TOKEN", "")
    if not host.startswith("https://") or not read_token:
        sys.exit("set DATABRICKS_HOST (https://...) and DATABRICKS_READ_TOKEN first")
    with _client(host, read_token) as read:
        record(read, host, "jobs_list", "/api/2.2/jobs/list", {"limit": 1})
        record(read, host, "jobs_get", "/api/2.2/jobs/get", {"job_id": job_id})
        record(read, host, "runs_list_job", "/api/2.2/jobs/runs/list", {"job_id": job_id, "limit": 5,
                                                                         "expand_tasks": "true"})
        record(read, host, "runs_list_all", "/api/2.2/jobs/runs/list", {"limit": 1, "completed_only": "true"})
        run = record(read, host, "runs_get", "/api/2.2/jobs/runs/get", {"run_id": run_id, "include_history": "true"})
        for task in (run or {}).get("tasks") or []:
            if (task.get("state") or {}).get("result_state") in ("FAILED", "TIMEDOUT"):
                record(read, host, f"runs_get_output_{task['task_key']}", "/api/2.2/jobs/runs/get-output",
                       {"run_id": task["run_id"]})
    write_token = os.environ.get("DATABRICKS_WRITE_TOKEN", "")
    if write_token:
        with _client(host, write_token) as write:
            record(write, host, "write_me", "/api/2.0/preview/scim/v2/Me", {"attributes": "userName,groups"})
            record(write, host, "write_job_permissions", f"/api/2.0/permissions/jobs/{job_id}")
    print(f"saved to {OUT}; read the files before committing them")


if __name__ == "__main__":
    if len(sys.argv) != 3 or not all(a.isdigit() for a in sys.argv[1:]):
        sys.exit("usage: record_contract.py <job id> <failed run id>")
    main(int(sys.argv[1]), int(sys.argv[2]))
