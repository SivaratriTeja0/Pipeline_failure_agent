"""Hero demo, end to end, against a LOCAL throwaway Airflow in Docker (Phase 8, Y4).

    python -m demo.live_test.run_hero_live --airflow 2.10.5 [--keep] [--record-fixtures]
    python -m demo.live_test.run_hero_live --airflow 2.10.5 --interactive [--skip-build] [--keep]

--interactive (Airflow 2.10.5 only), the three-scenario rehearsal: waits until the hero, the sensor pair and the
declared DAG have all failed as designed (and the probe and the upstream succeeded after them), starts the agent in
LIVE mode (MAX_HEALING_CYCLES=3, for scenario 3's three diagnoses) and its Streamlit UI on 127.0.0.1:8502, asks for a
presenter password (never echoed or stored), and waits while you do every step yourself in the browser. When you type
done it checks real Airflow and the request log (exactly three real clears, one per scenario; nothing else changed),
then tears down.

What it does, in order (every step is recorded in demo/live_test/results/airflow-<version>.json):

 1. starts the pinned Airflow (demo/live_test/docker-compose*.yml, 127.0.0.1:8080 only) and waits for it;
 2. creates the least-privilege users from the README: ``triage_reader`` (Viewer) and ``triage_writer`` (clear only,
    as narrow as Airflow allows), with fresh random passwords that are never printed or written to disk;
 3. deploys the throwaway DAGs. Both are scheduled ``@once`` and unpaused at creation, so Airflow's own scheduler
    starts them; this script never triggers, pauses or changes anything in Airflow (SPEC L2). ``triage_live_test``
    (extract -> load -> publish) fails once with a connection reset; ``triage_live_probe`` waits for that failure,
    then succeeds in the same pool (the cause-cleared evidence);
 4. starts a recording proxy and the agent's API in containers on the Airflow network. The API reaches Airflow only
    through the proxy (its only AIRFLOW_ALLOWED_HOSTS entry), so every request the agent makes is recorded;
 5. Phase A, DRY_RUN: Connect Airflow -> import pipeline -> admin grants write access and turns healing on ->
    Diagnose (scripted MOCK LLM, deterministic) -> approve with a real password sign-in -> expect "Dry run complete",
    no non-GET request and no change in Airflow;
 6. Phase B, LIVE (TokenAuthProvider, DEMO_MODE=false, HEALING_ENABLED=true, HEALING_EXECUTION_MODE=LIVE): the same
    flow through execution and verification to Healthy;
 7. asserts against real Airflow and the recorded log: cleared set == approved enumerated set; no other task
    instance changed; exactly one mutating request (dry_run=false), preceded only by Airflow's dry-run listing;
    the read user sent only GET; DRY_RUN sent no non-GET request;
 8. optionally records the agent's GET responses as contract fixtures (secrets scrubbed);
 9. tears everything down unless --keep.

The permission probe (what else the write credentials could do) is NOT in this script: SPEC L2 forbids code that
performs those operations anywhere in the repository. Its one-time results are in
demo/live_test/results/permission_probe_2026-10-12.json; docs/airflow_compat.md has the manual checklist.

Only the local Airflow on 127.0.0.1 is ever contacted. Nothing here talks to a shared or production Airflow.
"""

import argparse
import base64
import getpass
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

import httpx

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
RESULTS = HERE / "results"
IMAGE = "pipeline_failure_agent-api"
AIRFLOW = "http://127.0.0.1:8080"
RECORDER = "http://127.0.0.1:8099"
API = "http://127.0.0.1:8100"
UI = "http://127.0.0.1:8502"
UI_CONTAINER = "triage-live-ui"
PRESENTER = "presenter"
MIN_PASSWORD = 12  # security/auth.py MIN_PASSWORD_LENGTH
DAG_ID, PROBE_DAG = "triage_live_test", "triage_live_probe"
DECLARED_DAG, UPSTREAM_DAG, DOWNSTREAM_DAG = "triage_live_declared", "triage_live_upstream", "triage_live_downstream"
ALL_DAGS = (DAG_ID, PROBE_DAG, DECLARED_DAG, UPSTREAM_DAG, DOWNSTREAM_DAG)
TASKS = ("extract", "load", "publish")
UPSERT = {"writes": "upsert", "repeat_safe": "yes", "state": "none", "overlap": "not_allowed"}
WRITES_NOTHING = {**UPSERT, "writes": "none"}
ANSWERS = {t: UPSERT for t in TASKS}
# The rehearsal (--interactive, --rehearsal): what each DAG is imported with, and the one declared upstream dependency.
IMPORTS = {DAG_ID: ANSWERS, DECLARED_DAG: ANSWERS, UPSTREAM_DAG: {"export": UPSERT},
           DOWNSTREAM_DAG: {"wait_for_upstream": WRITES_NOTHING, "report": WRITES_NOTHING}}
DECLARED_UPSTREAM = {DOWNSTREAM_DAG: {"wait_for_upstream": [{"dag_id": UPSTREAM_DAG}]}}
SENSOR_TIMEOUT_SECONDS = 60  # demo/live_test/dags/live_test_logic.py (the DAG folder is not importable from here)
# Scenario 3 diagnoses the declared run three times (BLOCKED; declared; revoked, declared again), so the rehearsal
# agent allows a chain of three healing cycles. The scripted hero keeps the default (2).
REHEARSAL_MAX_HEALING_CYCLES = 3


@dataclass(frozen=True)
class Scenario:
    name: str
    dag_id: str
    task_id: str               # the failed task the presenter diagnoses
    cleared: tuple[str, ...]   # the task instances its one approved clear covers


SCENARIOS = (Scenario("hero", DAG_ID, "load", ("load", "publish")),
             Scenario("sensor", DOWNSTREAM_DAG, "wait_for_upstream", ("wait_for_upstream", "report")),
             Scenario("declared", DECLARED_DAG, "load", ("load", "publish")))


@dataclass(frozen=True)
class Target:
    version: str
    compose: str
    api_version: str
    project: str


TARGETS = {
    "2.10.5": Target("2.10.5", "docker-compose.yml", "v1", "triage-live-2105"),
    "3.3.2": Target("3.3.2", "docker-compose.airflow3.yml", "v2", "triage-live-332"),
}


class LiveRunError(RuntimeError):
    pass


# ----------------------------------------------------------------------------- small helpers


class Report:
    def __init__(self, target: Target) -> None:
        self.target = target
        self.steps: list[dict[str, Any]] = []
        self.checks: list[dict[str, Any]] = []
        self.data: dict[str, Any] = {}
        self.started = datetime.now(timezone.utc)

    def step(self, name: str, **detail: Any) -> None:
        self.steps.append({"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "step": name, **detail})
        print(f"[{self.target.version}] {name}" + (f": {detail}" if detail else ""), flush=True)

    def check(self, name: str, ok: bool, detail: Any = None) -> bool:
        self.checks.append({"check": name, "ok": bool(ok), "detail": detail})
        print(f"[{self.target.version}] {'PASS' if ok else 'FAIL'} {name}" + (f" -- {detail}" if detail else ""),
              flush=True)
        return bool(ok)

    @property
    def ok(self) -> bool:
        return bool(self.checks) and all(c["ok"] for c in self.checks)

    def write(self, prefix: str = "") -> Path:
        RESULTS.mkdir(exist_ok=True)
        path = RESULTS / f"{prefix}airflow-{self.target.version}.json"
        payload = {"airflow_version": self.target.version, "api_version": self.target.api_version,
                   "started_at": self.started.isoformat(timespec="seconds"),
                   "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                   "passed": self.ok, "checks": self.checks, "steps": self.steps, "data": self.data}
        path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
        return path


def run(args: list[str], *, env_names: dict[str, str] | None = None, input_text: str | None = None,
        check: bool = True, timeout: float = 600) -> subprocess.CompletedProcess:
    """Run a command. Secret values travel only in the child's environment (``docker -e NAME`` reads them from
    there), never on the command line or in output."""
    env = dict(os.environ)
    env.update(env_names or {})
    result = subprocess.run(args, capture_output=True, text=True, env=env, input=input_text, timeout=timeout)
    if check and result.returncode != 0:
        raise LiveRunError(f"command failed ({args[0]} {args[1] if len(args) > 1 else ''}): "
                           f"{(result.stderr or result.stdout)[-800:]}")
    return result


def wait_for(what: str, probe, timeout: float, interval: float = 3.0) -> Any:
    deadline = time.monotonic() + timeout
    last: Any = None
    while time.monotonic() < deadline:
        try:
            last = probe()
            if last:
                return last
        except (httpx.HTTPError, LiveRunError, KeyError, ValueError) as exc:
            last = f"{type(exc).__name__}: {exc}"
        time.sleep(interval)
    raise LiveRunError(f"timed out waiting for {what} (last: {str(last)[:300]})")


def port_free(port: int) -> bool:
    try:
        httpx.get(f"http://127.0.0.1:{port}/", timeout=1.0)
        return False
    except httpx.HTTPError:
        return True


# ----------------------------------------------------------------------------- the operator's Airflow access


class AirflowOps:
    """What the operator reads directly from Airflow (health, DAGs, runs, task-instance state), with the admin
    account. Read-only: GET requests plus, on Airflow 3, obtaining JWTs from POST /auth/token."""

    def __init__(self, target: Target, container: str) -> None:
        self.target = target
        self.container = container
        self.v2 = target.api_version == "v2"
        self.prefix = f"/api/{target.api_version}"
        self.admin = self.client_for("admin", self.password("admin"))

    def password(self, user: str) -> str:
        """Airflow 2 standalone writes the admin password to a file; Airflow 3's SimpleAuthManager writes every
        configured user's generated password to a JSON file. Read in memory only."""
        if self.v2:
            raw = run(["docker", "exec", self.container, "cat",
                       "/opt/airflow/simple_auth_manager_passwords.json.generated"]).stdout
            return json.loads(raw)[user]
        if user != "admin":
            raise LiveRunError("Airflow 2 users other than admin get passwords from this script")
        return run(["docker", "exec", self.container, "cat", "/opt/airflow/standalone_admin_password.txt"]
                   ).stdout.strip()

    def token(self, username: str, password: str) -> str:
        """Airflow 3 REST accepts only a JWT (Basic auth gets 401). The operator obtains it; the agent never does."""
        r = httpx.post(f"{AIRFLOW}/auth/token", json={"username": username, "password": password}, timeout=30.0)
        r.raise_for_status()
        return r.json()["access_token"]

    def client_for(self, username: str, password: str) -> httpx.Client:
        if self.v2:
            return httpx.Client(base_url=AIRFLOW, timeout=30.0,
                                headers={"Authorization": f"Bearer {self.token(username, password)}"})
        return httpx.Client(base_url=AIRFLOW, timeout=30.0, auth=httpx.BasicAuth(username, password))

    def get(self, path: str, **params: Any) -> Any:
        r = self.admin.get(self.prefix + path, params=params or None)
        r.raise_for_status()
        return r.json()

    def health_ok(self) -> bool:
        r = httpx.get(f"{AIRFLOW}{self.prefix}/{'monitor/health' if self.v2 else 'health'}", timeout=5.0)
        return r.status_code == 200 and r.json().get("scheduler", {}).get("status") == "healthy"

    def dag_ready(self, dag_id: str) -> bool:
        r = self.admin.get(f"{self.prefix}/dags/{dag_id}")
        return r.status_code == 200 and not r.json().get("has_import_errors")

    def first_run(self, dag_id: str) -> dict[str, Any] | None:
        """The run the scheduler created for an ``@once`` DAG (read-only)."""
        runs = self.get(f"/dags/{dag_id}/dagRuns", limit=10)["dag_runs"]
        return runs[0] if runs else None

    def run_state(self, dag_id: str, run_id: str) -> str | None:
        return self.get(f"/dags/{dag_id}/dagRuns/{quote(run_id, safe='')}").get("state")

    def task_instances(self, dag_id: str, run_id: str) -> dict[str, dict[str, Any]]:
        items = self.get(f"/dags/{dag_id}/dagRuns/{quote(run_id, safe='')}/taskInstances")["task_instances"]
        return {ti["task_id"]: {k: ti.get(k) for k in ("state", "try_number", "start_date", "end_date", "map_index",
                                                       "duration")}
                for ti in items}

    def task_log(self, dag_id: str, run_id: str, task_id: str, try_number: int) -> str:
        """One attempt's task log as plain text (GET only)."""
        r = self.admin.get(f"{self.prefix}/dags/{dag_id}/dagRuns/{quote(run_id, safe='')}/taskInstances/{task_id}"
                           f"/logs/{try_number}", headers={"Accept": "text/plain"})
        r.raise_for_status()
        return r.text

    def scenario_runs(self) -> dict[str, dict[str, Any]]:
        """Every rehearsal DAG's @once run: its id, state and task instances (read-only). Missing runs are absent."""
        out = {}
        for dag in ALL_DAGS:
            run_ = self.first_run(dag)
            if run_ is not None:
                out[dag] = {"run_id": run_["dag_run_id"], "state": run_.get("state"),
                            "tis": self.task_instances(dag, run_["dag_run_id"])}
        return out

    def all_task_instances(self) -> dict[str, dict[str, Any]]:
        out = {}
        for dag in ALL_DAGS:
            for run_ in self.get(f"/dags/{dag}/dagRuns", limit=100)["dag_runs"]:
                for task, ti in self.task_instances(dag, run_["dag_run_id"]).items():
                    out[f"{dag}/{run_['dag_run_id']}/{task}"] = ti
        return out


# ----------------------------------------------------------------------------- the agent (API in a container)


class Agent:
    """The agent's API container plus the operator's HTTP session to it."""

    def __init__(self, network: str, mode: str, reader: tuple[str, str], writer: tuple[str, str],
                 api_version: str, tokens: tuple[str, str] | None = None, *, rehearsal: bool = False) -> None:
        self.name = f"triage-live-api-{mode.lower()}"
        self.mode = mode
        self.rehearsal = rehearsal
        self.network = network
        self.reader, self.writer = reader, writer
        self.api_version = api_version
        self.airflow_tokens = tokens  # (read JWT, write JWT) for Airflow 3; None for Airflow 2 (basic auth)
        self.http = httpx.Client(base_url=API, timeout=60.0)
        self.tokens: dict[str, str] = {}

    def fixed_env(self) -> dict[str, str]:
        """The agent's non-secret settings. LLM keys are set to empty strings (MOCK), never left unset."""
        fixed = {"DEMO_MODE": "false", "AUTH_PROVIDER": "token", "HEALING_ENABLED": "true",
                 "HEALING_EXECUTION_MODE": self.mode, "AIRFLOW_ALLOWED_HOSTS": "recorder",
                 "VERIFY_POLL_SECONDS": "5", "VERIFY_TIMEOUT_SECONDS": "420", "RECONCILE_INTERVAL_SECONDS": "5",
                 "ANTHROPIC_API_KEY": "", "OPENAI_API_KEY": "", "ALLOW_LIVE_LLM": "false",
                 "DATABASE_URL": "sqlite:////data/triage.db", "DEPLOYMENT_CUSTOMER_ID": "live-kit"}
        if self.rehearsal:
            fixed["MAX_HEALING_CYCLES"] = str(REHEARSAL_MAX_HEALING_CYCLES)
        return {**fixed, **self.reference_lists()}

    @staticmethod
    def reference_lists() -> dict[str, str]:
        """SPEC B4: exactly the env: names this kit's connections use, per purpose. No wildcards."""
        return {"CREDENTIAL_ENV_READ_NAMES": "KIT_READ_USERNAME,KIT_READ_PASSWORD,KIT_READ_TOKEN",
                "CREDENTIAL_ENV_WRITE_NAMES": "KIT_WRITE_USERNAME,KIT_WRITE_PASSWORD,KIT_WRITE_TOKEN"}

    def start(self) -> None:
        run(["docker", "rm", "-f", self.name], check=False)
        # KIT_* variables are what the connection's env: references name (SPEC B4: listed exactly, per purpose).
        # No AIRFLOW_WRITE_*: LIVE refuses it (SPEC B5); write access is the connection's own. LIVE needs a valid
        # SECRETS_ENCRYPTION_KEY (it keys the credential fingerprint): a fresh one per run, never written anywhere.
        if self.airflow_tokens:
            env = {"KIT_READ_TOKEN": self.airflow_tokens[0], "KIT_WRITE_TOKEN": self.airflow_tokens[1]}
        else:
            env = {"KIT_READ_USERNAME": self.reader[0], "KIT_READ_PASSWORD": self.reader[1],
                   "KIT_WRITE_USERNAME": self.writer[0], "KIT_WRITE_PASSWORD": self.writer[1]}
        env["SECRETS_ENCRYPTION_KEY"] = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")
        fixed = self.fixed_env()
        args = ["docker", "run", "-d", "--rm", "--name", self.name, "--network", self.network,
                "-p", "127.0.0.1:8100:8000"]
        for name, value in fixed.items():
            args += ["-e", f"{name}={value}"]
        for name in env:
            args += ["-e", name]  # value taken from this process's child environment, never the command line
        run(args + [IMAGE], env_names=env)
        wait_for("the agent API", lambda: self.http.get("/health").json()["status"] == "ok", 120)

    def stop(self) -> None:
        run(["docker", "rm", "-f", self.name], check=False)

    def principal(self, pid: str, roles: str, *, password: str | None = None) -> None:
        out = run(["docker", "exec", self.name, "python", "-m", "api.cli", "create-principal", "--id", pid,
                   "--type", "HUMAN", "--roles", roles]).stdout
        match = re.search(r"bearer token \(shown once, store it securely\): (\S+)", out)
        if not match:
            raise LiveRunError(f"could not create principal {pid}")
        self.tokens[pid] = match.group(1)
        if password:
            run(["docker", "exec", "-i", self.name, "python", "-m", "api.cli", "set-password", "--id", pid,
                 "--password-stdin"], input_text=password + "\n")

    def login(self, pid: str, password: str) -> str:
        r = self.http.post("/auth/login", json={"principal_id": pid, "password": password})
        if r.status_code != 200:
            raise LiveRunError(f"sign-in failed for {pid}: {r.status_code}")
        return r.json()["token"]

    def call(self, method: str, path: str, token: str, **kw: Any) -> Any:
        r = self.http.request(method, path, headers={"Authorization": f"Bearer {token}"}, **kw)
        if r.status_code >= 400:
            raise LiveRunError(f"{method} {path} -> {r.status_code} {r.text[:400]}")
        return r.json()


# ----------------------------------------------------------------------------- one agent pass (DRY_RUN or LIVE)


def agent_pass(report: Report, ops: AirflowOps, agent: Agent, run_id: str) -> dict[str, Any]:
    mode = agent.mode
    agent.start()
    report.step(f"{mode}: agent API started", container=agent.name)
    admin_password, approver_password = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    agent.principal("live-engineer", "ENGINEER")
    agent.principal("live-admin", "ADMIN", password=admin_password)
    # SPEC L5: only a listed HUMAN APPROVER approves; the ADMIN role never does
    agent.principal("live-approver", "APPROVER", password=approver_password)
    engineer = agent.tokens["live-engineer"]
    admin = agent.login("live-admin", admin_password)  # a real password sign-in -> session token
    approver = agent.login("live-approver", approver_password)
    report.step(f"{mode}: principals created; live-admin and live-approver signed in with a password")

    read_creds = ({"username": None, "password": None, "token": "env:KIT_READ_TOKEN"} if agent.airflow_tokens
                  else {"username": "env:KIT_READ_USERNAME", "password": "env:KIT_READ_PASSWORD", "token": None})
    write_creds = ({"username": None, "password": None, "token": "env:KIT_WRITE_TOKEN"} if agent.airflow_tokens
                   else {"username": "env:KIT_WRITE_USERNAME", "password": "env:KIT_WRITE_PASSWORD",
                         "token": None})
    conn = agent.call("POST", "/airflow-connections", engineer, json={
        "name": f"Local live-test Airflow {ops.target.version}", "base_url": "http://recorder:8099",
        "web_url": AIRFLOW,  # the agent reads through the recorder; people open Airflow in their browser here
        "environment": "development", "api_version": agent.api_version, **read_creds})
    cid = conn["connection_id"]
    tested = agent.call("POST", f"/airflow-connections/{cid}/test", engineer, json={})
    report.step(f"{mode}: Connect Airflow", connection=cid, test=tested)
    if not tested.get("ok"):
        raise LiveRunError(f"connection test failed: {tested}")
    dags = agent.call("GET", f"/airflow-connections/{cid}/dags", engineer)["dags"]
    if not any(d["pipeline_id"] == DAG_ID for d in dags):
        raise LiveRunError(f"{DAG_ID} not visible to the read user")
    agent.call("POST", f"/airflow-connections/{cid}/pipelines", engineer,
               json={"pipeline_id": DAG_ID, "answers": ANSWERS})
    agent.call("PUT", f"/airflow-connections/{cid}/write-credentials", admin, json=write_creds)
    registration = agent.call("GET", f"/pipelines/{DAG_ID}", engineer)
    registration.update(healing_enabled=True, allowed_actions=["RETRY_FAILED_TASK"], approver_ids=["live-approver"])
    agent.call("POST", "/pipelines/register", admin, json=registration)
    report.step(f"{mode}: pipeline imported via Connect Airflow; admin granted write access and enabled healing")

    failed = agent.call("GET", f"/airflow-connections/{cid}/failed-runs", engineer, params={"limit": 20})
    if not any(i["dag_run_id"] == run_id for i in failed["items"]):
        raise LiveRunError(f"failed run {run_id} not listed on Failed Runs: {failed}")
    triage = agent.call("POST", "/triage", engineer,
                        json={"pipeline_id": DAG_ID, "airflow_ref": {"dag_run_id": run_id, "task_id": "load"}})
    incident, rep = triage["incident_id"], triage["report"]
    diagnosis = {k: rep[k] for k in ("failure_category", "confidence", "rerun_safety", "remediation_class",
                                     "remediation_confidence", "incident_state", "llm_mode")}
    report.step(f"{mode}: diagnosed", incident=incident, **diagnosis)
    report.check(f"{mode}: diagnosis is AUTOMATABLE with SAFE rerun safety (scripted MOCK LLM)",
                 rep["remediation_class"] == "AUTOMATABLE" and rep["rerun_safety"] == "SAFE"
                 and rep["llm_mode"] == "MOCK", diagnosis)
    solution = agent.call("GET", f"/incidents/{incident}/solution", approver)  # the approver sees Accept & fix
    view, plan = solution["plan"], solution["plan"]["plan"]
    approved_set = sorted((t["task_id"], t.get("map_index"), t["try_number"]) for t in plan["task_instances_to_clear"])
    report.step(f"{mode}: plan", action=plan["action_type"], scope=plan["recovery_scope"], tasks=approved_set,
                mode=plan["execution_mode"])

    before = ops.all_task_instances()
    seq_before = len(recorded())
    body = {"plan_version": plan["plan_version"], "displayed_plan_hash": view["server_plan_hash"],
            "conditions_acknowledged": [c["condition_id"] for c in plan["conditions"]]}
    approval = agent.call("POST", solution["card"]["primary_action"]["endpoint"], approver, json=body)
    report.step(f"{mode}: approved by live-approver (password session)", decided_by=approval.get("decided_by"))

    def settled() -> dict[str, Any] | None:
        progress = agent.call("GET", f"/incidents/{incident}/progress", engineer)
        return None if progress["active"] else progress

    progress = wait_for(f"{mode} outcome", settled, 480 if mode == "LIVE" else 60, interval=5)
    final_plan = agent.call("GET", f"/remediation/{plan['remediation_id']}", engineer)["plan"]
    report.step(f"{mode}: outcome", state=progress["incident_state"], title=progress["outcome"]["title"],
                healthy=progress["healthy"], execution_status=final_plan["execution_status"],
                verification=final_plan["verification_status"], executed=final_plan["executed"])
    after = ops.all_task_instances()
    log = recorded()
    agent_requests = log[seq_before:]
    audit = [e["event_type"] for e in agent.call("GET", f"/incidents/{incident}/audit", engineer)["events"]]
    chain = agent.call("GET", "/audit/verify", engineer)
    report.check(f"{mode}: audit chain valid", chain.get("valid") is True)
    return {"incident": incident, "plan": final_plan, "approved_set": approved_set, "progress": progress,
            "before": before, "after": after, "log_all": log, "log_after_approval": agent_requests, "audit": audit,
            "connection_id": cid}


def recorded() -> list[dict[str, Any]]:
    return httpx.get(f"{RECORDER}/_recorder/log", timeout=10).json()


FINISHED = frozenset({"success", "failed", "upstream_failed", "skipped", "removed"})


def quiet(ops: "AirflowOps") -> dict[str, dict] | None:
    """Every task instance of every live-test DAG, once each DAG has a run and all of them are finished; else None."""
    tis = ops.all_task_instances()
    dags_with_runs = {key.split("/", 1)[0] for key in tis}
    if set(ALL_DAGS) - dags_with_runs:
        return None
    return tis if all((ti or {}).get("state") in FINISHED for ti in tis.values()) else None


def changed(before: dict[str, dict], after: dict[str, dict]) -> dict[str, tuple]:
    return {k: (before.get(k), after.get(k)) for k in set(before) | set(after) if before.get(k) != after.get(k)}


# ----------------------------------------------------------------------------- fixtures


FIXTURE_ROUTES = [  # (fixture file, method, path regex)
    ("version.json", r"/version$"), ("health.json", r"/(monitor/)?health$"),
    ("dag.json", rf"/dags/{DAG_ID}$"), ("dags.json", r"/dags$"), ("dag_details.json", rf"/dags/{DAG_ID}/details$"),
    ("tasks.json", rf"/dags/{DAG_ID}/tasks$"), ("dag_runs.json", rf"/dags/{DAG_ID}/dagRuns$"),
    ("dag_run.json", rf"/dags/{DAG_ID}/dagRuns/[^/]+$"),
    ("task_instances.json", rf"/dags/{DAG_ID}/dagRuns/[^/~]+/taskInstances$"),
    ("task_instance.json", rf"/dags/{DAG_ID}/dagRuns/[^/~]+/taskInstances/load$"),
    ("pool_task_instances.json", r"/dags/~/dagRuns/~/taskInstances$"),
    ("task_log.txt", rf"/dags/{DAG_ID}/dagRuns/[^/]+/taskInstances/load/logs/1$"),
]


# Airflow 3 returns a ``file_token`` (the DAG file location signed with the instance's secret key). Not a credential,
# but signed, and nothing reads it: redact it from fixtures.
_SIGNED_FIELD = re.compile(r'("file_token": )"[^"]*"')


def redact_fixture_text(text: str) -> str:
    from security.secrets import scrub_secrets

    return _SIGNED_FIELD.sub(r'\1"<REDACTED: signed with the instance secret key>"', scrub_secrets(text).text)


def record_fixtures(report: Report, log: list[dict[str, Any]], run_id: str) -> Path:

    target = REPO / "tests" / "contract" / "fixtures" / f"airflow_{report.target.version.replace('.', '_')}_recorded"
    target.mkdir(parents=True, exist_ok=True)
    written = {}
    for name, pattern in FIXTURE_ROUTES:
        hit = next((e for e in log if e["method"] == "GET" and e.get("status") == 200
                    and re.search(rf"/api/{report.target.api_version}{pattern}", e["path"])), None)
        if hit is None:
            continue
        body = hit["response"]
        text = body if isinstance(body, str) else json.dumps(body, indent=2, sort_keys=True)
        (target / name).write_text(redact_fixture_text(text) + "\n", encoding="utf-8")
        written[name] = {"path": hit["path"], "query": hit["query"]}
    clears = [e for e in log if e["method"] == "POST" and e["path"].endswith("/clearTaskInstances")]
    for e in clears:
        name = "clear_dry_run.json" if (e.get("request") or {}).get("dry_run") else "clear.json"
        (target / name).write_text(json.dumps({"request": e["request"], "status": e["status"],
                                               "response": e["response"]}, indent=2, sort_keys=True) + "\n",
                                   encoding="utf-8")
        written[name] = {"path": e["path"]}
    manifest = {"provenance": f"RECORDED FROM A LIVE AIRFLOW {report.target.version} (local Docker, "
                              f"{datetime.now(timezone.utc).date().isoformat()}) by demo/live_test/run_hero_live.py; "
                              "secrets scrubbed; Authorization headers were never recorded",
                "airflow_version": report.target.version, "api_version": report.target.api_version,
                "dag_run_id": run_id, "files": written}
    (target / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    report.step("fixtures recorded", directory=str(target.relative_to(REPO)), files=sorted(written))
    return target


# ----------------------------------------------------------------------------- presenting (--pause)


def pause(enabled: bool, message: str, *, prompt: Callable[[str], str] = input) -> None:
    """For a live presentation: show where things stand and wait for Enter. Does nothing unless --pause."""
    if not enabled:
        return
    print("\n" + "=" * 78 + "\n" + message + "\n" + "=" * 78, flush=True)
    prompt("Press Enter to continue... ")


def rehearsal_failed_message(target: Target, container: str, run_ids: dict[str, str]) -> str:
    lines = [f"  {s.name}: DAG {s.dag_id}, run {run_ids[s.dag_id]}: {s.task_id} FAILED" for s in SCENARIOS]
    return (f"ALL THREE SCENARIOS HAVE FAILED (Airflow {target.version}). Show them before the agent does anything:\n"
            f"  Airflow UI: {AIRFLOW}  user: admin\n"
            f"  password:   docker exec {container} cat /opt/airflow/standalone_admin_password.txt\n"
            + "\n".join(lines) + "\n"
            f"  {PROBE_DAG} succeeded in the same pool afterwards; {UPSTREAM_DAG} succeeded after the sensor gave up.\n"
            "Look only: do not clear, trigger or mark anything in Airflow (the agent would see the change and stop).\n"
            "Next: the agent and its UI start; you will choose a presenter password.")


def failed_dag_message(target: Target, container: str, run_id: str, interactive: bool = False) -> str:
    password_file = ("/opt/airflow/simple_auth_manager_passwords.json.generated (key \"admin\")"
                     if target.api_version == "v2" else "/opt/airflow/standalone_admin_password.txt")
    return (f"THE PIPELINE HAS FAILED (Airflow {target.version}). Show it before the agent does anything:\n"
            f"  Airflow UI: http://127.0.0.1:8080  user: admin\n"
            f"  password:   docker exec {container} cat {password_file.split(' ')[0]}"
            + (" (use the \"admin\" value)" if target.api_version == "v2" else "") + "\n"
            f"  DAG {DAG_ID}, run {run_id}: extract success, load FAILED (try 1, connection reset),\n"
            f"  publish upstream_failed. {PROBE_DAG} succeeded in the same pool afterwards.\n"
            "Look only: do not clear, trigger or mark anything in Airflow (the agent would see the change and stop).\n"
            + ("Next: the agent and its UI start; you will choose a presenter password." if interactive else
               "Next: the agent diagnoses and runs a DRY_RUN pass (nothing is changed)."))


# ----------------------------------------------------------------------------- interactive presentation


def ask_presenter_password(ask: Callable[[str], str] = getpass.getpass) -> str:
    """The presenter's agent password, typed twice without echo. Never printed, logged or written to disk."""
    while True:
        first = ask(f"Choose a password for '{PRESENTER}' (at least {MIN_PASSWORD} characters, not shown): ")
        if len(first) < MIN_PASSWORD:
            print(f"The password must be at least {MIN_PASSWORD} characters.", flush=True)
            continue
        if ask("Type it again: ") != first:
            print("The two passwords do not match.", flush=True)
            continue
        return first


def wait_until_done(message: str, *, prompt: Callable[[str], str] = input) -> None:
    """Show the steps and wait until the presenter types "done": a stray Enter must never end the session."""
    print("\n" + "=" * 78 + "\n" + message + "\n" + "=" * 78, flush=True)
    while prompt("Type done and press Enter when you have finished presenting: ").strip().lower() != "done":
        pass


def _ti(runs: dict[str, dict], dag: str, task: str) -> dict[str, Any]:
    return ((runs.get(dag) or {}).get("tis") or {}).get(task) or {}


def _states(runs: dict[str, dict], dag: str, tasks: tuple[str, ...]) -> tuple[Any, ...]:
    return tuple(_ti(runs, dag, t).get("state") for t in tasks)


def scenario_checks(runs: dict[str, dict]) -> list[tuple[str, bool, Any]]:
    """Did every rehearsal DAG fail (or succeed) as designed, in the right order? ``runs`` is
    ``AirflowOps.scenario_runs()``. Pure, so it is unit-tested; the timing checks are what only a live run can prove."""
    out: list[tuple[str, bool, Any]] = []
    for dag in (DAG_ID, DECLARED_DAG):
        got = _states(runs, dag, TASKS)
        out.append((f"{dag} failed as designed (extract success, load failed, publish upstream_failed)",
                    (runs.get(dag) or {}).get("state") == "failed" and got == ("success", "failed", "upstream_failed"),
                    got))
    got = _states(runs, DOWNSTREAM_DAG, ("wait_for_upstream", "report"))
    out.append((f"{DOWNSTREAM_DAG} failed as designed (wait_for_upstream failed, report upstream_failed)",
                (runs.get(DOWNSTREAM_DAG) or {}).get("state") == "failed"
                and got == ("failed", "upstream_failed"), got))
    sensor = _ti(runs, DOWNSTREAM_DAG, "wait_for_upstream")
    waited = sensor.get("duration")
    out.append((f"the sensor waited its full {SENSOR_TIMEOUT_SECONDS} s timeout before failing",
                waited is not None and float(waited) >= SENSOR_TIMEOUT_SECONDS, waited))
    export = _ti(runs, UPSTREAM_DAG, "export")
    out.append(("the upstream succeeded after the sensor gave up (DIRECT cause-cleared evidence for scenario 2)",
                (runs.get(UPSTREAM_DAG) or {}).get("state") == "success" and export.get("state") == "success"
                and bool(export.get("end_date")) and bool(sensor.get("end_date"))
                and export["end_date"] > sensor["end_date"],
                {"sensor_failed_at": sensor.get("end_date"), "upstream_succeeded_at": export.get("end_date")}))
    probe = _ti(runs, PROBE_DAG, "connectivity_probe")
    loads = [_ti(runs, dag, "load").get("end_date") for dag in (DAG_ID, DECLARED_DAG)]
    out.append(("the probe started after both loads failed (INFERRED cause-cleared evidence for scenarios 1 and 3)",
                (runs.get(PROBE_DAG) or {}).get("state") == "success" and probe.get("state") == "success"
                and all(loads) and bool(probe.get("start_date")) and probe["start_date"] > max(loads),
                {"loads_failed_at": loads, "probe_started_at": probe.get("start_date")}))
    return out


def clear_checks(log: list[dict[str, Any]], before: dict[str, dict], after: dict[str, dict], run_ids: dict[str, str],
                 reader: str, writer: str) -> list[tuple[str, bool, Any]]:
    """After the rehearsal: exactly three real clears, one per scenario, each for that scenario's failed run and
    tasks; nothing else changed in Airflow; the read account only read and the write account only cleared."""
    mutating = [e for e in log if e["method"] != "GET" and not (e.get("request") or {}).get("dry_run", False)]
    out: list[tuple[str, bool, Any]] = [
        ("exactly three real clears (clearTaskInstances, dry_run=false), one per scenario", len(mutating) == 3,
         [f"{e['method']} {e['path']}" for e in mutating])]
    for s in SCENARIOS:
        mine = [e for e in mutating if e["path"].endswith(f"/dags/{s.dag_id}/clearTaskInstances")]
        req = (mine[0].get("request") or {}) if len(mine) == 1 else {}
        out.append((f"{s.name}: one clear of {', '.join(s.cleared)} in run {run_ids.get(s.dag_id)}",
                    len(mine) == 1 and mine[0]["method"] == "POST" and mine[0].get("status") == 200
                    and req.get("dag_run_id") == run_ids.get(s.dag_id)
                    and sorted(req.get("task_ids") or []) == sorted(s.cleared) and req.get("only_failed") is True,
                    [e.get("request") for e in mine]))
    diff = changed(before, after)
    expected = {f"{s.dag_id}/{run_ids.get(s.dag_id)}/{t}" for s in SCENARIOS for t in s.cleared}
    out.append(("the task instances that changed are exactly the three approved sets", set(diff) == expected,
                {"changed": sorted(diff), "expected": sorted(expected)}))
    reader_methods = sorted({e["method"] for e in log if e.get("user") == reader})
    out.append(("the read user sent only GET", reader_methods == ["GET"], reader_methods))
    writer_requests = sorted({f"{e['method']} {e['path']}" for e in log if e.get("user") == writer})
    out.append(("the write user sent only clearTaskInstances", all(
        r.startswith("POST ") and r.endswith("/clearTaskInstances") for r in writer_requests), writer_requests))
    return out


def wait_for_scenarios(report: Report, ops: AirflowOps) -> dict[str, str]:
    """Wait until every rehearsal DAG's run has settled (the three scenarios failed; the probe and the upstream, after
    its automatic retry, succeeded), then check they did so as designed. Returns each scenario's failed run id."""
    def settled() -> dict[str, dict] | None:
        runs = ops.scenario_runs()
        done = len(runs) == len(ALL_DAGS) and all(r["state"] in ("success", "failed") for r in runs.values())
        return runs if done else None

    runs = wait_for("all three scenarios to fail and the probe and upstream to succeed", settled, 900, interval=5)
    report.step("rehearsal DAG runs settled", runs={d: {"run_id": r["run_id"], "state": r["state"],
                                                        "tis": {t: v["state"] for t, v in r["tis"].items()}}
                                                    for d, r in runs.items()})
    for name, ok, detail in scenario_checks(runs):
        report.check(name, ok, detail)
    report.data["scenario_runs"] = runs
    return {s.dag_id: runs[s.dag_id]["run_id"] for s in SCENARIOS}


def interactive_steps_message(target: Target, container: str, run_ids: dict[str, str]) -> str:
    hero, sensor, declared = (run_ids.get(s.dag_id, "?") for s in SCENARIOS)
    return (f"READY. Airflow {target.version}: all three scenarios have failed; the agent runs in LIVE mode.\n"
            f"  Airflow UI (look only): {AIRFLOW}  user admin, password:\n"
            f"      docker exec {container} cat /opt/airflow/standalone_admin_password.txt\n"
            f"  Agent UI:               {UI}  sign in as \"{PRESENTER}\" with the password you just chose\n"
            "Setup (once)\n"
            "  1. Connect Airflow: Airflow URL http://recorder:8099, Airflow web address http://127.0.0.1:8080,\n"
            "     environment development, username env:KIT_READ_USERNAME, password env:KIT_READ_PASSWORD.\n"
            "     Connect, then Test.\n"
            f"  2. Same page, Import pipelines, four DAGs. {DAG_ID}, {DECLARED_DAG} and {UPSTREAM_DAG}:\n"
            "     every task 'Upserts by key', 'Yes, same result', 'Nothing', 'Not allowed'.\n"
            f"     {DOWNSTREAM_DAG} (wait_for_upstream and report): 'Writes nothing', 'Yes, same result',\n"
            "     'Nothing', 'Not allowed'. Check the import screen shows the marker-helper tip.\n"
            "  3. Same page, Write access for healing: username env:KIT_WRITE_USERNAME,\n"
            "     password env:KIT_WRITE_PASSWORD. Save write access: expect 'Write access verified'.\n"
            "  4. Register Pipeline, for each of the four DAGs: healing_enabled on;\n"
            f"     Allowed actions RETRY_FAILED_TASK; Approver ids {PRESENTER}.\n"
            f"     For {DOWNSTREAM_DAG} also set Declared upstream dependencies to\n"
            '     {"wait_for_upstream": [{"dag_id": "triage_live_upstream"}]}\n'
            f"Scenario 1: the hero ({DAG_ID}, run {hero})\n"
            "  1. Failed Runs: Diagnose load. The Solution card names load, quotes 'Connection reset by peer',\n"
            "     and its headline, cause and steps have no [MOCK] text (AI-written risk lines are labelled [MOCK]).\n"
            "  2. Open in Airflow > Failed task log: Airflow opens load's log with the helper's [triage] line.\n"
            "  3. Tick every condition, Accept & fix, watch it reach Healthy.\n"
            f"Scenario 2: sensor timeout, declared upstream ({DOWNSTREAM_DAG}, run {sensor})\n"
            "  1. Diagnose wait_for_upstream: category UPSTREAM_DEPENDENCY / late_arrival (not network); the evidence\n"
            "     says the task is a sensor that waited 1m 0s; the Remediation panel lists the upstream item, DIRECT.\n"
            "  2. Tick every condition, Accept & fix: the sensor finds the upstream done; the run reaches Healthy.\n"
            f"Scenario 3: owner declaration ({DECLARED_DAG}, run {declared})\n"
            "  1. Diagnose load: BLOCKED, 'safety is not proven', with a step naming the helper and the declaration.\n"
            "  2. Register Pipeline > Owner idempotency declarations, task load: tick both statements, Declare.\n"
            "  3. Pipelines: your name, today's date, expiry 90 days out.\n"
            "  4. Diagnose again: SAFE_WITH_CONDITIONS, remediation confidence MEDIUM, and the condition\n"
            "     'Rerun safety rests on an owner declaration, not on evidence: ...'. Do NOT accept yet.\n"
            "  5. Revoke the declaration, with a reason: the pending plan becomes BLOCKED, 'idempotency declaration\n"
            "     changed'.\n"
            "  6. Declare again, Diagnose again, tick every condition (the declaration one too),\n"
            "     Accept & fix: Healthy.\n"
            f"  7. Audit Log, pipeline:{DECLARED_DAG}: declared, revoked, declared, each by you.\n"
            "  Do not clear, trigger or mark anything in Airflow yourself (the agent would see the change and stop).\n"
            "When you have finished presenting, type done here: the script checks real Airflow and the request log\n"
            "(exactly three real clears, one per scenario; nothing else changed; the read account only read), then\n"
            "removes the agent, the UI and (unless --keep) the throwaway Airflow.")


def start_recorder(network: str, report: Report) -> None:
    run(["docker", "rm", "-f", "triage-live-recorder"], check=False)
    run(["docker", "run", "-d", "--rm", "--name", "triage-live-recorder", "--network", network,
         "--network-alias", "recorder", "-p", "127.0.0.1:8099:8099", "-v", f"{HERE}:/live:ro", IMAGE,
         "python", "/live/recorder.py", "--upstream", "http://airflow:8080", "--port", "8099"])
    wait_for("the recorder", lambda: httpx.get(f"{RECORDER}/_recorder/log", timeout=3).status_code == 200, 60)
    report.step("recording proxy started (the agent's only allowed Airflow host)")


def interactive_session(report: Report, ops: AirflowOps, agent: Agent, network: str, run_ids: dict[str, str],
                        reader: tuple[str, str], writer: tuple[str, str], container: str) -> None:
    """LIVE agent + Streamlit UI; the presenter does every step. Afterwards, read-only checks against Airflow."""
    agent.start()
    agent.principal(PRESENTER, "ENGINEER,APPROVER,ADMIN", password=ask_presenter_password())
    report.step("LIVE agent started; presenter principal created (password chosen at the prompt, not stored)",
                max_healing_cycles=agent.fixed_env().get("MAX_HEALING_CYCLES", "default"))
    run(["docker", "rm", "-f", UI_CONTAINER], check=False)
    run(["docker", "run", "-d", "--rm", "--name", UI_CONTAINER, "--network", network, "-p", "127.0.0.1:8502:8501",
         "-e", f"TRIAGE_API_URL=http://{agent.name}:8000", "-e", "FORWARDED_ALLOW_IPS=", IMAGE, "streamlit", "run", "frontend/streamlit_app.py",
         "--server.address", "0.0.0.0", "--server.port", "8501", "--server.headless", "true",
         "--browser.gatherUsageStats", "false"])
    wait_for("the agent UI", lambda: httpx.get(f"{UI}/_stcore/health", timeout=3).status_code == 200, 120)
    report.step("agent UI started", url=UI)
    httpx.post(f"{RECORDER}/_recorder/reset", timeout=10)
    before = ops.all_task_instances()
    wait_until_done(interactive_steps_message(ops.target, container, run_ids))

    after = ops.all_task_instances()
    log = recorded()
    for s in SCENARIOS:
        state = ops.run_state(s.dag_id, run_ids[s.dag_id])
        report.check(f"interactive: {s.name}: the failed run now succeeded in Airflow", state == "success", state)
    for name, ok, detail in clear_checks(log, before, after, run_ids, reader[0], writer[0]):
        report.check(f"interactive: {name}", ok, detail)
    report.data["interactive"] = {"requests": len(log), "changed": sorted(changed(before, after))}


# ----------------------------------------------------------------------------- scripted rehearsal (--rehearsal, A6)


REHEARSAL_PRINCIPAL = "live-presenter"
HELPER_MARKER = "[triage] target_write=none_confirmed failure_stage=pre_write"
DECLARATION_CONDITION = "Rerun safety rests on an owner declaration, not on evidence: "


class Rehearsal:
    """Every Part B step a presenter would do in the UI, through the same API, as one HUMAN principal holding
    ENGINEER, APPROVER and ADMIN (like the presenter), signed in with a password."""

    def __init__(self, report: Report, ops: AirflowOps, agent: Agent, run_ids: dict[str, str]) -> None:
        self.report, self.ops, self.agent, self.run_ids = report, ops, agent, run_ids
        self.token = ""

    def call(self, method: str, path: str, **kw: Any) -> Any:
        return self.agent.call(method, path, self.token, **kw)

    def check(self, name: str, ok: bool, detail: Any = None) -> bool:
        return self.report.check(f"rehearsal: {name}", ok, detail)

    def setup(self) -> None:
        password = secrets.token_urlsafe(24)
        self.agent.principal(REHEARSAL_PRINCIPAL, "ENGINEER,APPROVER,ADMIN", password=password)
        self.token = self.agent.login(REHEARSAL_PRINCIPAL, password)
        conn = self.call("POST", "/airflow-connections", json={
            "name": "Local live-test Airflow 2.10.5", "base_url": "http://recorder:8099", "web_url": AIRFLOW,
            "environment": "development", "api_version": self.agent.api_version, "username": "env:KIT_READ_USERNAME",
            "password": "env:KIT_READ_PASSWORD", "token": None})
        cid = conn["connection_id"]
        tested = self.call("POST", f"/airflow-connections/{cid}/test", json={})
        self.check("Connect Airflow: the connection test passed", tested.get("ok") is True, tested)
        listing = self.call("GET", f"/airflow-connections/{cid}/dags")
        self.check("the import screen shows the marker-helper tip",
                   "dag_helpers/triage_marker.py" in (listing.get("marker_tip") or ""))
        for dag, answers in IMPORTS.items():
            self.call("POST", f"/airflow-connections/{cid}/pipelines", json={"pipeline_id": dag, "answers": answers})
        saved = self.call("PUT", f"/airflow-connections/{cid}/write-credentials", json={
            "username": "env:KIT_WRITE_USERNAME", "password": "env:KIT_WRITE_PASSWORD", "token": None})
        self.check("write access verified (one dry-run preview by the write user)",
                   (saved.get("write_check") or {}).get("status") == "verified", saved.get("write_check"))
        for dag in IMPORTS:
            reg = self.call("GET", f"/pipelines/{dag}")
            reg.update(healing_enabled=True, allowed_actions=["RETRY_FAILED_TASK"],
                       approver_ids=[REHEARSAL_PRINCIPAL])
            if dag in DECLARED_UPSTREAM:
                reg["upstream_dependencies"] = DECLARED_UPSTREAM[dag]
            self.call("POST", "/pipelines/register", json=reg)
        self.report.step("rehearsal setup: connected, four DAGs imported and registered, write access saved",
                         connection=cid)

    def diagnose(self, s: Scenario) -> tuple[str, dict[str, Any]]:
        triage = self.call("POST", "/triage", json={"pipeline_id": s.dag_id, "airflow_ref": {
            "dag_run_id": self.run_ids[s.dag_id], "task_id": s.task_id}})
        rep = triage["report"]
        self.report.step(f"rehearsal {s.name}: diagnosed", incident=triage["incident_id"], **{
            k: rep.get(k) for k in ("failure_category", "failure_subcategory", "rerun_safety", "remediation_class",
                                    "remediation_confidence", "incident_state", "llm_mode")})
        self.check(f"{s.name}: llm_mode is MOCK", rep.get("llm_mode") == "MOCK", rep.get("llm_mode"))
        return triage["incident_id"], rep

    def accept_and_fix(self, s: Scenario, incident: str) -> None:
        solution = self.call("GET", f"/incidents/{incident}/solution")
        view = solution["plan"]
        plan = view["plan"]
        self.check(f"{s.name}: the plan clears exactly {', '.join(s.cleared)}",
                   sorted(t["task_id"] for t in plan["task_instances_to_clear"]) == sorted(s.cleared),
                   plan["task_instances_to_clear"])
        self.check(f"{s.name}: nothing blocks approval", solution.get("healing_off_reasons") == [],
                   solution.get("healing_off_reasons"))
        body = {"plan_version": plan["plan_version"], "displayed_plan_hash": view["server_plan_hash"],
                "conditions_acknowledged": [c["condition_id"] for c in plan["conditions"]]}
        self.call("POST", solution["card"]["primary_action"]["endpoint"], json=body)

        def settled() -> dict[str, Any] | None:
            progress = self.call("GET", f"/incidents/{incident}/progress")
            return None if progress["active"] else progress

        progress = wait_for(f"{s.name} outcome", settled, 480, interval=5)
        final = self.call("GET", f"/remediation/{plan['remediation_id']}")["plan"]
        self.check(f"{s.name}: Healthy (executed, VERIFIED)",
                   progress["healthy"] is True and final["executed"] is True
                   and final["verification_status"] == "VERIFIED", progress["outcome"]["title"])

    def hero(self) -> None:
        s = SCENARIOS[0]
        log = self.ops.task_log(s.dag_id, self.run_ids[s.dag_id], "load", 1)
        marker_lines = [line for line in log.splitlines() if HELPER_MARKER in line]
        self.check("hero: load's real task log has the helper's [triage] line (logged by triage_marker.py)",
                   bool(marker_lines) and all("triage_marker.py" in line for line in marker_lines), marker_lines)
        incident, rep = self.diagnose(s)
        self.check("hero: AUTOMATABLE, SAFE", rep["remediation_class"] == "AUTOMATABLE"
                   and rep["rerun_safety"] == "SAFE", {k: rep[k] for k in ("remediation_class", "rerun_safety")})
        card = self.call("GET", f"/incidents/{incident}/solution")
        shown = card["card"]
        code_written = [shown["headline"], shown["plain_cause"]["text"]] + [
            step["text"] if isinstance(step, dict) else step for step in shown["steps"]]
        self.check("hero: the headline names load, the cause quotes the connection reset, and the headline, cause "
                   "and steps (written by code) have no [MOCK] text",
                   "load" in shown["headline"] and "Connection reset by peer" in shown["plain_cause"]["text"]
                   and shown["llm_written"] == [] and not any("[MOCK]" in t for t in code_written),
                   {"headline": shown["headline"], "llm_written": shown["llm_written"]})
        ai_lines = [r for r in shown["risks"] if r.startswith("(AI-written)")]
        if shown.get("suggested_change"):
            ai_lines.append(json.dumps(shown["suggested_change"]))
        self.check("hero: every AI-written line on the card is labelled [MOCK] (SPEC B3)",
                   all("[MOCK]" in line for line in ai_lines), ai_lines)
        links = {link["key"]: link["url"] for link in card.get("airflow_links") or []}
        self.check("hero: an Open in Airflow link goes to the failed task log at the web address",
                   links.get("task_log", "").startswith(AIRFLOW), links)
        self.accept_and_fix(s, incident)

    def sensor(self) -> None:
        s = SCENARIOS[1]
        incident, rep = self.diagnose(s)
        self.check("sensor: UPSTREAM_DEPENDENCY / late_arrival, not network",
                   (rep["failure_category"], rep["failure_subcategory"]) == ("UPSTREAM_DEPENDENCY", "late_arrival"),
                   (rep["failure_category"], rep["failure_subcategory"]))
        waits = [e for e in rep["evidence"] if e["metadata"].get("duration_reading") == "SENSOR_WAIT"]
        seconds = waits[0]["value"].get("failed_seconds") if waits else None
        self.check(f"sensor: the evidence says it is a sensor that waited at least {SENSOR_TIMEOUT_SECONDS} s",
                   seconds is not None and seconds >= SENSOR_TIMEOUT_SECONDS,
                   waits[0]["description"] if waits else None)
        plan = rep.get("remediation_plan") or {}
        upstream = [e for e in rep["evidence"] if (e["metadata"].get("declared_dependency") or {}).get("dag_id")
                    == UPSTREAM_DAG]
        self.check("sensor: the declared upstream is DIRECT cause-cleared evidence of the plan",
                   rep["remediation_class"] == "AUTOMATABLE" and bool(upstream)
                   and upstream[0]["metadata"].get("cause_cleared_basis") == "DIRECT"
                   and upstream[0]["evidence_id"] in (plan.get("cause_cleared_evidence_ids") or []),
                   [e["description"] for e in upstream])
        self.accept_and_fix(s, incident)

    def declaration(self, action: str) -> dict[str, Any]:
        base = f"/pipelines/{DECLARED_DAG}/tasks/load/idempotency-declaration"
        if action == "declare":
            return self.call("POST", base, json={"same_final_state": True, "no_external_side_effects": True})
        return self.call("POST", f"{base}/revoke", json={"reason": "rehearsal: revoke before approval"})

    def declared(self) -> None:
        s = SCENARIOS[2]
        first, rep = self.diagnose(s)
        self.check("declared: BLOCKED, rerun safety UNKNOWN (no marker, no declaration)",
                   rep["remediation_class"] == "BLOCKED" and rep["rerun_safety"] == "UNKNOWN",
                   {k: rep[k] for k in ("remediation_class", "rerun_safety")})
        card = json.dumps(self.call("GET", f"/incidents/{first}/solution")["card"])
        self.check("declared: a step names the helper and the declaration",
                   "triage_marker.py" in card and "declar" in card.lower())
        made = self.declaration("declare")
        expires = datetime.fromisoformat(made["expires_at"]) - datetime.fromisoformat(made["declared_at"])
        self.check("declared: the declaration names the principal and expires 90 days out",
                   made["declared_by"] == REHEARSAL_PRINCIPAL and made["valid"] is True and expires.days == 90,
                   {k: made.get(k) for k in ("declared_by", "declared_at", "expires_at", "valid")})
        second, rep = self.diagnose(s)
        plan = rep.get("remediation_plan") or {}
        texts = [c["text"] for c in plan.get("conditions") or []]
        self.check("declared: re-diagnosed into a new incident: SAFE_WITH_CONDITIONS, MEDIUM, with the declaration "
                   "condition", second != first and rep["remediation_class"] == "AUTOMATABLE"
                   and rep["rerun_safety"] == "SAFE_WITH_CONDITIONS" and rep["remediation_confidence"] == "MEDIUM"
                   and any(t.startswith(DECLARATION_CONDITION + REHEARSAL_PRINCIPAL + " declared on") for t in texts),
                   texts)
        self.declaration("revoke")
        voided = self.call("GET", f"/remediation/{plan['remediation_id']}")["plan"]
        self.check("declared: revoking BLOCKS the pending plan ('idempotency declaration changed')",
                   voided["execution_status"] == "BLOCKED"
                   and "idempotency declaration changed" in (voided.get("block_reason") or ""),
                   voided.get("block_reason"))
        self.declaration("declare")
        third, rep = self.diagnose(s)
        self.check("declared: declared again and re-diagnosed: a new AUTOMATABLE incident",
                   third not in (first, second) and rep["remediation_class"] == "AUTOMATABLE",
                   rep["remediation_class"])
        self.accept_and_fix(s, third)
        events = self.call("GET", f"/incidents/{quote('pipeline:' + DECLARED_DAG, safe=':')}/audit")["events"]
        trail = [(e["event_type"], e["actor"]) for e in events if e["event_type"].startswith("IDEMPOTENCY_")]
        me = f"HUMAN:{REHEARSAL_PRINCIPAL}"
        self.check("declared: the pipeline audit shows declared, revoked, declared, each by the presenter",
                   trail == [("IDEMPOTENCY_DECLARED", me), ("IDEMPOTENCY_REVOKED", me), ("IDEMPOTENCY_DECLARED", me)],
                   trail)


def rehearsal_pass(report: Report, ops: AirflowOps, agent: Agent, run_ids: dict[str, str],
                   reader: tuple[str, str], writer: tuple[str, str]) -> None:
    """A6: the whole Part B rehearsal, scripted, against the real local Airflow, then the same checks as after an
    interactive "done"."""
    agent.start()
    report.step("LIVE rehearsal agent started", max_healing_cycles=agent.fixed_env().get("MAX_HEALING_CYCLES"))
    httpx.post(f"{RECORDER}/_recorder/reset", timeout=10)
    before = ops.all_task_instances()
    r = Rehearsal(report, ops, agent, run_ids)
    r.setup()
    r.hero()
    r.sensor()
    r.declared()
    after = ops.all_task_instances()
    log = recorded()
    for s in SCENARIOS:
        state = ops.run_state(s.dag_id, run_ids[s.dag_id])
        report.check(f"rehearsal: {s.name}: the failed run now succeeded in Airflow", state == "success", state)
    for name, ok, detail in clear_checks(log, before, after, run_ids, reader[0], writer[0]):
        report.check(f"rehearsal: {name}", ok, detail)
    chain = r.call("GET", "/audit/verify")
    report.check("rehearsal: audit chain valid", chain.get("valid") is True)
    report.data["rehearsal"] = {"requests": len(log), "changed": sorted(changed(before, after))}


# ----------------------------------------------------------------------------- main flow


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m demo.live_test.run_hero_live")
    parser.add_argument("--airflow", choices=sorted(TARGETS), required=True)
    parser.add_argument("--keep", action="store_true", help="leave the containers running afterwards")
    parser.add_argument("--record-fixtures", action="store_true")
    parser.add_argument("--skip-build", action="store_true", help="reuse the existing agent image")
    parser.add_argument("--pause", action="store_true",
                        help="for a presentation: stop after the DAG fails, after the dry run and after the fix")
    parser.add_argument("--interactive", action="store_true",
                        help="Airflow 2.10.5 only: start the LIVE agent and its UI on 127.0.0.1:8502 and do every "
                             "step yourself in the browser")
    parser.add_argument("--rehearsal", action="store_true",
                        help="Airflow 2.10.5 only: the scripted three-scenario rehearsal (every Part B step "
                             "through the API, LIVE), which must pass before an interactive rehearsal")
    args = parser.parse_args(argv)
    target = TARGETS[args.airflow]
    if args.interactive and args.rehearsal:
        print("use either --interactive or --rehearsal, not both", file=sys.stderr)
        return 2
    if (args.interactive or args.rehearsal) and target.api_version != "v1":
        print(f"--{'interactive' if args.interactive else 'rehearsal'} supports Airflow 2.10.5 only (the UI's Connect "
              "Airflow form uses API v1).", file=sys.stderr)
        return 2
    three_scenarios = args.interactive or args.rehearsal
    report = Report(target)
    if shutil.which("docker") is None:
        print("Docker is not available; the live validation was NOT run. See README 'Validating against a real "
              "Airflow' for the manual checklist.", file=sys.stderr)
        return 2
    for port in (8080, 8099, 8100) + ((8502,) if args.interactive else ()):
        if not port_free(port):
            print(f"port {port} on 127.0.0.1 is in use; stop whatever is using it first", file=sys.stderr)
            return 2

    compose = ["docker", "compose", "-p", target.project, "-f", str(HERE / target.compose)]
    container = f"{target.project}-airflow-1"
    network = f"{target.project}_default"
    reader = ("triage_reader", secrets.token_urlsafe(18))  # Airflow 3: replaced by the generated passwords
    writer = ("triage_writer", secrets.token_urlsafe(18))
    tokens: tuple[str, str] | None = None
    agents: list[Agent] = []
    try:
        if not args.skip_build:
            run(["docker", "build", "-q", "-t", IMAGE, str(REPO)], timeout=1800)
            report.step("agent image built from this checkout")
        run(compose + ["up", "-d"], timeout=900)
        report.step("airflow started", image=f"apache/airflow:{target.version}")
        marker = "simple_auth_manager_passwords" if target.api_version == "v2" else "standalone_admin_password"
        wait_for("airflow container", lambda: marker in run(["docker", "exec", container, "ls", "/opt/airflow"],
                                                            check=False).stdout, 300)
        wait_for("airflow health", lambda: AirflowOps(target, container).health_ok(), 600)  # slow first start
        ops = AirflowOps(target, container)
        if target.api_version == "v2":
            reader = ("triage_reader", ops.password("triage_reader"))
            writer = ("triage_writer", ops.password("triage_writer"))
            tokens = (ops.token(*reader), ops.token(*writer))
            report.step("users from the compose file (SimpleAuthManager): triage_reader=viewer, triage_writer=user; "
                        "JWTs obtained by the operator (24 h lifetime)")
        else:
            run(["docker", "exec", "-e", "TRIAGE_READER_PASSWORD", "-e", "TRIAGE_WRITER_PASSWORD", container, "bash",
                 "/opt/live_test/setup_users.sh"], env_names={"TRIAGE_READER_PASSWORD": reader[1],
                                                             "TRIAGE_WRITER_PASSWORD": writer[1]}, timeout=300)
            report.step("least-privilege users created", reader=reader[0], writer=writer[0])
        wait_for("the live-test DAGs parsed", lambda: all(ops.dag_ready(d) for d in ALL_DAGS), 300)
        version = ops.get("/version")
        report.data["airflow_reported_version"] = version.get("version")

        # Every DAG is @once and unpaused at creation: Airflow's scheduler starts them. Nothing here triggers runs.
        if three_scenarios:
            run_ids = wait_for_scenarios(report, ops)
            run_id = run_ids[DAG_ID]
            pause(args.interactive or args.pause, rehearsal_failed_message(target, container, run_ids))
        else:
            hero = wait_for("the scheduler's hero run", lambda: ops.first_run(DAG_ID), 300, interval=5)
            run_id = hero["dag_run_id"]
            wait_for("the hero run to fail", lambda: ops.run_state(DAG_ID, run_id) == "failed", 400, interval=5)
            tis = ops.task_instances(DAG_ID, run_id)
            report.step("hero run failed", run_id=run_id, task_instances=tis)
            report.check("throwaway DAG failed as designed (extract success, load failed, publish upstream_failed)",
                         (tis["extract"]["state"], tis["load"]["state"], tis["publish"]["state"])
                         == ("success", "failed", "upstream_failed"), tis)
            probe = wait_for("the scheduler's probe run", lambda: ops.first_run(PROBE_DAG), 300, interval=5)
            wait_for("the probe run", lambda: ops.run_state(PROBE_DAG, probe["dag_run_id"]) == "success", 300,
                     interval=5)
            probe_ti = ops.task_instances(PROBE_DAG, probe["dag_run_id"])["connectivity_probe"]
            report.check("probe task started after load failed (valid cause-cleared evidence)",
                         probe_ti["start_date"] > tis["load"]["end_date"],
                         {"load_failed_at": tis["load"]["end_date"], "probe_started_at": probe_ti["start_date"]})
            # The other DAGs in the folder (the rehearsal's scenarios) run on their own too. The "nothing else
            # changed" checks compare snapshots, so the baseline must be quiet: every task instance finished.
            settled_tis = wait_for("every live-test DAG to finish its run", lambda: quiet(ops), 600, interval=5)
            report.step("every live-test DAG finished its run before the agent started",
                        task_instances=len(settled_tis))
            pause(args.pause, failed_dag_message(target, container, run_id))
        start_recorder(network, report)

        if args.interactive:
            live = Agent(network, "LIVE", reader, writer, target.api_version, tokens, rehearsal=True)
            agents.append(live)
            interactive_session(report, ops, live, network, run_ids, reader, writer, container)
        elif args.rehearsal:
            live = Agent(network, "LIVE", reader, writer, target.api_version, tokens, rehearsal=True)
            agents.append(live)
            rehearsal_pass(report, ops, live, run_ids, reader, writer)
        else:
            # ---------------- Phase A: DRY_RUN
            dry = Agent(network, "DRY_RUN", reader, writer, target.api_version, tokens)
            agents.append(dry)
            a = agent_pass(report, ops, dry, run_id)
            dry.stop()
            non_get = [f"{e['method']} {e['path']}" for e in a["log_all"] if e["method"] != "GET"]
            report.check("DRY_RUN: outcome is 'Dry run complete', never Healthy",
                         a["progress"]["outcome"]["title"].startswith("Dry run complete") and not a["progress"]["healthy"]
                         and a["plan"]["executed"] is False, a["progress"]["outcome"]["title"])
            report.check("DRY_RUN: the agent sent no non-GET request to Airflow", non_get == [], non_get)
            report.check("DRY_RUN: nothing changed in Airflow", changed(a["before"], a["after"]) == {},
                         changed(a["before"], a["after"]))
            report.data["dry_run"] = {"requests": len(a["log_all"]), "audit": a["audit"]}
            pause(args.pause, f"DRY_RUN DONE: {a['progress']['outcome']['title']}.\n"
                  f"  The agent diagnosed the failure, a person approved the exact plan, and it only recorded what it\n"
                  f"  would clear: {len(a['log_all'])} requests to Airflow, {len(non_get)} of them changes.\n"
                  f"  Airflow still shows load FAILED (refresh the Grid to check).\n"
                  "Next: the LIVE pass. After approval the agent sends ONE clear for load and publish, then verifies.")

            # ---------------- Phase B: LIVE
            httpx.post(f"{RECORDER}/_recorder/reset", timeout=10)
            live = Agent(network, "LIVE", reader, writer, target.api_version, tokens)
            agents.append(live)
            b = agent_pass(report, ops, live, run_id)
            live.stop()
            report.check("LIVE: incident reached Healthy (VERIFIED, RESOLVED)",
                         b["progress"]["healthy"] is True and b["plan"]["verification_status"] == "VERIFIED"
                         and b["plan"]["executed"] is True, b["progress"]["outcome"]["title"])
            diff = changed(b["before"], b["after"])
            hero_keys = {f"{DAG_ID}/{run_id}/{t}" for t, _, _ in b["approved_set"]}
            report.check("LIVE: the task instances that changed are exactly the approved enumerated set",
                         set(diff) == hero_keys, {"changed": sorted(diff), "approved": sorted(hero_keys)})
            report.check("LIVE: every cleared task instance ran again and succeeded",
                         all(b["after"][k]["state"] == "success" and b["after"][k]["try_number"] > b["before"][k]["try_number"]
                             for k in hero_keys), {k: (b["before"][k], b["after"][k]) for k in hero_keys})
            report.check("LIVE: no other task instance changed (extract, other runs, the probe DAG)",
                         all(k in hero_keys for k in diff), sorted(set(diff) - hero_keys))
            log = b["log_all"]
            non_get = [e for e in log if e["method"] != "GET"]
            mutating = [e for e in non_get if not (e.get("request") or {}).get("dry_run", False)]
            # Dry-run previews: the executor's listing (reset_dag_runs=true, just before the clear) and the SPEC B4
            # write-access check sent once when write access is saved (reset_dag_runs=false).
            previews = [e for e in non_get if (e.get("request") or {}).get("dry_run") is True]
            listing = [e for e in previews if e["request"].get("reset_dag_runs") is True]
            write_checks = [e for e in previews if e["request"].get("reset_dag_runs") is False]
            report.check("LIVE: exactly one mutating request was sent (clearTaskInstances, dry_run=false)",
                         len(mutating) == 1 and mutating[0]["path"].endswith(f"/dags/{DAG_ID}/clearTaskInstances")
                         and mutating[0]["status"] == 200,
                         [{k: e.get(k) for k in ("method", "path", "status", "request", "user")} for e in mutating])
            if mutating:
                req = mutating[0]["request"]
                # The exact pinned body: only the approved tasks, in the failed run; every include_* expansion off;
                # only_failed on; reset_dag_runs on (re-queues the EXISTING run; no new run is created).
                expected = {"dry_run": False, "dag_run_id": run_id,
                            "task_ids": sorted({t for t, _, _ in b["approved_set"]}), "only_failed": True,
                            "only_running": False, "include_upstream": False, "include_downstream": False,
                            "include_future": False, "include_past": False, "reset_dag_runs": True}
                report.check("LIVE: the clear request is exactly the pinned body for the approved tasks in the failed run",
                             {**req, "task_ids": sorted(req.get("task_ids", []))} == expected, req)
            report.check("LIVE: exactly one write-access check when write access was saved (dry_run=true, "
                         "reset_dag_runs=false, by the write user, answered 200, before the executor's listing)",
                         len(write_checks) == 1 and write_checks[0]["user"] == writer[0]
                         and write_checks[0]["status"] == 200 and bool(listing)
                         and write_checks[0]["seq"] < listing[0]["seq"],
                         [f"{e['user']} {e['path']} status={e['status']}" for e in write_checks])
            report.check("LIVE: the only other non-GET requests are that check and Airflow's own dry-run listing, "
                         "just before the clear",
                         len(listing) == 1 and len(non_get) == 3 and listing[0]["seq"] < mutating[0]["seq"]
                         if mutating else False, [f"{e['method']} {e['path']} dry_run={e['request'].get('dry_run')} "
                                                  f"reset_dag_runs={e['request'].get('reset_dag_runs')}"
                                                  for e in non_get])
            reader_methods = sorted({e["method"] for e in log if e["user"] == reader[0]})
            writer_requests = sorted({f"{e['method']} {e['path']}" for e in log if e["user"] == writer[0]})
            report.check("LIVE: the read user sent only GET", reader_methods == ["GET"], reader_methods)
            report.check("LIVE: the write user sent only clearTaskInstances", all(
                r.startswith("POST ") and r.endswith("/clearTaskInstances") for r in writer_requests), writer_requests)
            report.data["live"] = {"requests": len(log), "audit": b["audit"], "approved_set": b["approved_set"],
                                   "clear_request": mutating[0]["request"] if mutating else None,
                                   "clear_response": mutating[0]["response"] if mutating else None,
                                   "dry_run_listing": listing[0]["response"] if listing else None}
            if args.record_fixtures:
                record_fixtures(report, a["log_all"] + log, run_id)

            pause(args.pause and not args.keep,
                  f"LIVE DONE: {b['progress']['outcome']['title']}.\n"
                  "  Refresh the Airflow Grid: load shows try 1 FAILED and try 2 SUCCESS, publish SUCCESS, extract\n"
                  "  untouched, all in the same run. Event Log: one clear by triage_writer.\n"
                  "Next: Enter tears the throwaway Airflow down (use --keep to leave it running).")
            report.data["permission_probe"] = ("not run by this script (SPEC L2 forbids such code in the repository); "
                                               "see demo/live_test/results/permission_probe_2026-10-12.json and the "
                                               "manual checklist in docs/airflow_compat.md")
    except LiveRunError as exc:
        report.check("live run completed", False, str(exc))
    finally:
        for agent in agents:
            agent.stop()
        run(["docker", "rm", "-f", "triage-live-recorder"], check=False)
        if args.interactive:
            run(["docker", "rm", "-f", UI_CONTAINER], check=False)
        if not args.keep:
            try:
                run(compose + ["down", "-v"], check=False, timeout=600)
            except subprocess.TimeoutExpired:
                pass
            left = run(["docker", "ps", "-a", "--filter", f"label=com.docker.compose.project={target.project}",
                        "--format", "{{.Names}}"], check=False).stdout.split()
            report.check("teardown removed every live-test container", not left, left)
        path = report.write("interactive-" if args.interactive else "rehearsal-" if args.rehearsal else "")
        print(f"[{target.version}] {'ALL CHECKS PASSED' if report.ok else 'SOME CHECKS FAILED'}; results: "
              f"{path.relative_to(REPO)}", flush=True)
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
