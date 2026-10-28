"""Realistic ETL pipelines, end to end, against a LOCAL throwaway Airflow 2.10.5 and Postgres "warehouse" in Docker.

    python -m demo.live_test.run_etl_live --scripted     [--skip-build] [--keep]
    python -m demo.live_test.run_etl_live --interactive  [--skip-build] [--keep]

Four pipelines in demo/live_test/etl/dags fail for real (see etl_logic.py), scheduled @once and started by Airflow's
own scheduler; this script never triggers, pauses or changes anything in Airflow (SPEC L2):

  sales_daily_etl       load_daily_sales loses its warehouse session (pre-write)  -> a retry the agent may propose
  customer_dim_refresh  column "email" does not exist (upstream rename)           -> manual fix, no retry
  finance_export        conn_id finance_sftp isn't defined                         -> manual fix, no retry
  inventory_snapshot    killed with SIGKILL, return code -9 (as by the OOM killer) -> never retried

warehouse_healthcheck succeeds in the same pool after the load failed (the cause-cleared evidence).

The agent runs LIVE (token auth, DEMO_MODE=false, MOCK model: no LLM call) behind the recording proxy, so every
request it sends to Airflow is recorded. --scripted does every step through the API and checks the outcome;
--interactive starts the UI on 127.0.0.1:8502 and waits while you do the steps in the browser, then runs the same
read-only checks. Both: exactly one real clear (the sales load and its check), nothing else changed in Airflow, the
read account only read, the write account only cleared. Results: demo/live_test/results/etl-<mode>-airflow-2.10.5-<start time>.json, one file per run.
Only the local Airflow on 127.0.0.1 is ever contacted.
"""

import argparse
import json
import secrets
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from demo.live_test.run_hero_live import (AIRFLOW, IMAGE, PRESENTER, RECORDER, REPO, RESULTS, UI, UI_CONTAINER,
                                          Agent, AirflowOps, LiveRunError, Report, Target, ask_presenter_password,
                                          changed, port_free, recorded, run, start_recorder, wait_for,
                                          wait_until_done)

HERE = REPO / "demo" / "live_test" / "etl"
TARGET = Target("2.10.5", "etl/docker-compose.etl.yml", "v1", "triage-etl-2105")
CONTAINER = f"{TARGET.project}-airflow-1"
WAREHOUSE = f"{TARGET.project}-warehouse-1"
SALES, HEALTH = "sales_daily_etl", "warehouse_healthcheck"
CUSTOMER, FINANCE, INVENTORY = "customer_dim_refresh", "finance_export", "inventory_snapshot"
ALL_DAGS = (SALES, HEALTH, CUSTOMER, FINANCE, INVENTORY)
CLEARED = ("load_daily_sales", "validate_daily_sales")  # the one approved clear: the load and its check


def warehouse_env() -> dict[str, str]:
    """The warehouse password, new for each run, and the Airflow connection built from it. They reach the compose
    file only through the child's environment (run's env_names), never a file or the command line."""
    secret = secrets.token_urlsafe(24)  # URL-safe, so the connection URL needs no escaping
    return {"ETL_WAREHOUSE_PASSWORD": secret,
            "ETL_WAREHOUSE_CONN": f"postgresql://etl:{secret}@warehouse:5432/warehouse"}


READS_ONLY = {"writes": "none", "repeat_safe": "yes", "state": "none", "overlap": "not_allowed"}
UPSERT = {**READS_ONLY, "writes": "upsert"}
UNKNOWN = {"writes": "dont_know", "repeat_safe": "dont_know", "state": "dont_know", "overlap": "dont_know"}
IMPORTS = {
    SALES: {"extract_orders": READS_ONLY, "transform_orders": READS_ONLY, "load_daily_sales": UPSERT,
            "validate_daily_sales": READS_ONLY},
    CUSTOMER: {"load_dim_customer": UPSERT},
    FINANCE: {"export_to_finance": UNKNOWN},  # an export to another system: the owner does not know
    INVENTORY: {"build_snapshot": {**UPSERT, "writes": "overwrite"}},
}
FAILED_TASK = {SALES: "load_daily_sales", CUSTOMER: "load_dim_customer", FINANCE: "export_to_finance",
               INVENTORY: "build_snapshot"}


class EtlOps(AirflowOps):
    """The operator's read-only view of the ETL Airflow (admin account, GET only)."""

    def runs(self) -> dict[str, dict[str, Any]]:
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


def failure_checks(runs: dict[str, dict]) -> list[tuple[str, bool, Any]]:
    """Did every pipeline fail (and the health check succeed) as designed? Pure, so it is unit-tested."""
    def st(dag: str, task: str) -> Any:
        return (((runs.get(dag) or {}).get("tis") or {}).get(task) or {}).get("state")

    def ti(dag: str, task: str) -> dict[str, Any]:
        return ((runs.get(dag) or {}).get("tis") or {}).get(task) or {}

    sales = tuple(st(SALES, t) for t in ("extract_orders", "transform_orders", "load_daily_sales",
                                         "validate_daily_sales"))
    out = [(f"{SALES} failed as designed (extract, transform success; load failed; validate upstream_failed)",
            sales == ("success", "success", "failed", "upstream_failed"), sales)]
    for dag in (CUSTOMER, FINANCE, INVENTORY):
        out.append((f"{dag} failed as designed ({FAILED_TASK[dag]} failed)",
                    (runs.get(dag) or {}).get("state") == "failed" and st(dag, FAILED_TASK[dag]) == "failed",
                    st(dag, FAILED_TASK[dag])))
    load, ping = ti(SALES, "load_daily_sales"), ti(HEALTH, "warehouse_ping")
    out.append(("the warehouse ping started after the load failed (INFERRED cause-cleared evidence)",
                ping.get("state") == "success" and bool(load.get("end_date")) and bool(ping.get("start_date"))
                and ping["start_date"] > load["end_date"],
                {"load_failed_at": load.get("end_date"), "ping_started_at": ping.get("start_date")}))
    return out


def clear_checks(log: list[dict[str, Any]], before: dict, after: dict, sales_run: str, reader: str,
                 writer: str) -> list[tuple[str, bool, Any]]:
    """Exactly one real clear, of the sales load and its check in the failed run; nothing else changed; the read
    account only read and the write account only cleared."""
    mutating = [e for e in log if e["method"] != "GET" and not (e.get("request") or {}).get("dry_run", False)]
    req = (mutating[0].get("request") or {}) if len(mutating) == 1 else {}
    out = [("exactly one real clear (clearTaskInstances, dry_run=false), for the sales pipeline",
            len(mutating) == 1 and mutating[0]["method"] == "POST" and mutating[0].get("status") == 200
            and mutating[0]["path"].endswith(f"/dags/{SALES}/clearTaskInstances")
            and req.get("dag_run_id") == sales_run and sorted(req.get("task_ids") or []) == sorted(CLEARED)
            and req.get("only_failed") is True,
            [{"path": e["path"], "request": e.get("request")} for e in mutating])]
    diff = changed(before, after)
    expected = {f"{SALES}/{sales_run}/{t}" for t in CLEARED}
    out.append(("the task instances that changed are exactly the approved set", set(diff) == expected,
                {"changed": sorted(diff), "expected": sorted(expected)}))
    reader_methods = sorted({e["method"] for e in log if e.get("user") == reader})
    out.append(("the read user sent only GET", reader_methods == ["GET"], reader_methods))
    writer_requests = sorted({f"{e['method']} {e['path']}" for e in log if e.get("user") == writer})
    out.append(("the write user sent only clearTaskInstances",
                all(r.startswith("POST ") and r.endswith("/clearTaskInstances") for r in writer_requests),
                writer_requests))
    return out


NO_STEPS = ("no steps were done in this session: the agent sent no request to Airflow, so nothing else was checked "
            "(run it again and do the steps in the UI before typing done)")


def result_path(mode: str, started: datetime) -> Path:
    """Each run's own file, named by its start time (UTC), so a later run never overwrites an earlier one."""
    return RESULTS / f"etl-{mode}-airflow-{TARGET.version}-{started.astimezone(timezone.utc):%Y%m%dT%H%M%SZ}.json"


def steps_check(log: list[dict[str, Any]]) -> tuple[str, bool, Any]:
    """An interactive session in which the agent never contacted Airflow did not test anything."""
    return ("steps were done in the agent UI (the agent sent requests to Airflow)", bool(log),
            None if log else NO_STEPS)


class _NothingToCheck(Exception):
    """An interactive session ended before any step was done (see steps_check)."""


def save(report: Report, path: Path) -> Path:
    """The same content as Report.write, at this run's own path."""
    RESULTS.mkdir(exist_ok=True)
    payload = {"airflow_version": report.target.version, "api_version": report.target.api_version,
               "started_at": report.started.isoformat(timespec="seconds"),
               "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
               "passed": report.ok, "checks": report.checks, "steps": report.steps, "data": report.data}
    path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
    return path


def warehouse_rows() -> str:
    """The loaded day in the throwaway warehouse (read with psql inside its container; no secret involved)."""
    return run(["docker", "exec", WAREHOUSE, "psql", "-U", "etl", "-d", "warehouse", "-tAc",
                "SELECT sale_date, orders, revenue_usd FROM analytics.daily_sales ORDER BY sale_date"],
               check=False).stdout.strip()


# ----------------------------------------------------------------------------- scripted pass (--scripted)


class Scripted:
    """Every step a person would do in the UI, through the same API, as one HUMAN principal with ENGINEER,
    APPROVER and ADMIN, signed in with a password."""

    def __init__(self, report: Report, agent: Agent, run_ids: dict[str, str]) -> None:
        self.report, self.agent, self.run_ids = report, agent, run_ids
        self.token = ""

    def call(self, method: str, path: str, **kw: Any) -> Any:
        return self.agent.call(method, path, self.token, **kw)

    def check(self, name: str, ok: bool, detail: Any = None) -> bool:
        return self.report.check(f"scripted: {name}", ok, detail)

    def setup(self) -> None:
        password = secrets.token_urlsafe(24)
        self.agent.principal("etl-presenter", "ENGINEER,APPROVER,ADMIN", password=password)
        self.token = self.agent.login("etl-presenter", password)
        conn = self.call("POST", "/airflow-connections", json={
            "name": "Local ETL Airflow 2.10.5", "base_url": "http://recorder:8099", "web_url": AIRFLOW,
            "environment": "development", "api_version": "v1", "username": "env:KIT_READ_USERNAME",
            "password": "env:KIT_READ_PASSWORD", "token": None})
        cid = conn["connection_id"]
        self.check("Connect Airflow: the connection test passed",
                   self.call("POST", f"/airflow-connections/{cid}/test", json={}).get("ok") is True)
        for dag, answers in IMPORTS.items():
            self.call("POST", f"/airflow-connections/{cid}/pipelines", json={"pipeline_id": dag, "answers": answers})
        saved = self.call("PUT", f"/airflow-connections/{cid}/write-credentials", json={
            "username": "env:KIT_WRITE_USERNAME", "password": "env:KIT_WRITE_PASSWORD", "token": None})
        self.check("write access verified", (saved.get("write_check") or {}).get("status") == "verified",
                   saved.get("write_check"))
        for dag in IMPORTS:
            reg = self.call("GET", f"/pipelines/{dag}")
            reg.update(healing_enabled=True, allowed_actions=["RETRY_FAILED_TASK"], approver_ids=["etl-presenter"])
            self.call("POST", "/pipelines/register", json=reg)
        made = self.call("POST", f"/pipelines/{SALES}/tasks/validate_daily_sales/check-declaration", json={
            "covered_task_ids": ["load_daily_sales"], "checks_covered_data": True, "writes_nothing": True,
            "fails_when_check_fails": True})
        self.check("validate_daily_sales declared as a check task covering load_daily_sales",
                   made.get("valid") is True, {k: made.get(k) for k in ("declared_by", "valid", "reason")})
        self.report.step("scripted setup: connected, four pipelines imported and registered with healing on, write "
                         "access saved, check task declared", connection=cid)

    def diagnose(self, dag: str) -> tuple[str, dict[str, Any]]:
        triage = self.call("POST", "/triage", json={"pipeline_id": dag, "airflow_ref": {
            "dag_run_id": self.run_ids[dag], "task_id": FAILED_TASK[dag]}})
        rep = triage["report"]
        summary = {k: rep.get(k) for k in ("failure_category", "failure_subcategory", "confidence", "rerun_safety",
                                           "remediation_class", "remediation_confidence", "incident_state",
                                           "llm_mode")}
        card = self.call("GET", f"/incidents/{triage['incident_id']}/solution")["card"]
        summary["headline"] = card.get("headline")
        self.report.step(f"scripted {dag}: diagnosed", incident=triage["incident_id"], **summary)
        self.report.data.setdefault("diagnoses", {})[dag] = summary
        self.check(f"{dag}: llm_mode is MOCK", rep.get("llm_mode") == "MOCK", rep.get("llm_mode"))
        return triage["incident_id"], rep

    def sales(self) -> None:
        incident, rep = self.diagnose(SALES)
        self.check(f"{SALES}: NETWORK_CONNECTIVITY, SAFE, AUTOMATABLE",
                   (rep["failure_category"], rep["rerun_safety"], rep["remediation_class"])
                   == ("NETWORK_CONNECTIVITY", "SAFE", "AUTOMATABLE"),
                   (rep["failure_category"], rep["rerun_safety"], rep["remediation_class"]))
        solution = self.call("GET", f"/incidents/{incident}/solution")
        view = solution["plan"]
        plan = view["plan"]
        self.check(f"{SALES}: the plan clears exactly {', '.join(CLEARED)}",
                   sorted(t["task_id"] for t in plan["task_instances_to_clear"]) == sorted(CLEARED),
                   plan["task_instances_to_clear"])
        body = {"plan_version": plan["plan_version"], "displayed_plan_hash": view["server_plan_hash"],
                "conditions_acknowledged": [c["condition_id"] for c in plan["conditions"]]}
        self.call("POST", solution["card"]["primary_action"]["endpoint"], json=body)

        def settled() -> dict[str, Any] | None:
            progress = self.call("GET", f"/incidents/{incident}/progress")
            return None if progress["active"] else progress

        progress = wait_for(f"{SALES} outcome", settled, 480, interval=5)
        final = self.call("GET", f"/remediation/{plan['remediation_id']}")["plan"]
        result = final.get("verification_result") or {}
        self.check(f"{SALES}: Healthy, VERIFIED with STATE_AND_DATA_CHECKS (the declared check ran again and passed)",
                   progress["healthy"] is True and final["executed"] is True
                   and final["verification_status"] == "VERIFIED"
                   and final["verification_depth"] == "STATE_AND_DATA_CHECKS",
                   {"title": progress["outcome"]["title"], "depth": final["verification_depth"],
                    "result": str(result)[:300]})
        self.report.data["sales_outcome"] = {"title": progress["outcome"]["title"],
                                             "verification": final["verification_status"],
                                             "depth": final["verification_depth"]}

    def manual(self, dag: str) -> None:
        _, rep = self.diagnose(dag)
        plan = rep.get("remediation_plan") or {}
        self.check(f"{dag}: no executable plan (class {rep['remediation_class']})",
                   rep["remediation_class"] != "AUTOMATABLE" and not plan.get("action_type"),
                   {k: rep.get(k) for k in ("failure_category", "remediation_class", "rerun_safety")})


# ----------------------------------------------------------------------------- interactive (--interactive)


def steps_message(run_ids: dict[str, str]) -> str:
    return (f"READY. Four pipelines have failed in the local Airflow 2.10.5; the agent runs LIVE (MOCK model).\n"
            f"  Airflow UI (look only): {AIRFLOW}  user admin, password:\n"
            f"      docker exec {CONTAINER} cat /opt/airflow/standalone_admin_password.txt\n"
            f"  Agent UI:               {UI}  sign in as \"{PRESENTER}\" with the password you just chose\n"
            "Setup (once)\n"
            "  1. Connect Airflow: Airflow URL http://recorder:8099, web address http://127.0.0.1:8080, environment\n"
            "     development, username env:KIT_READ_USERNAME, password env:KIT_READ_PASSWORD. Connect, then Test.\n"
            "  2. Same page, import four pipelines (not warehouse_healthcheck):\n"
            f"     {SALES}: load_daily_sales 'Upserts by key'; extract_orders, transform_orders and\n"
            "       validate_daily_sales 'Writes nothing'; all 'Yes, same result', 'Nothing', 'Not allowed'.\n"
            f"     {CUSTOMER}: load_dim_customer 'Upserts by key', 'Yes, same result', 'Nothing', 'Not allowed'.\n"
            f"     {FINANCE}: export_to_finance 'Don't know' for every question.\n"
            f"     {INVENTORY}: build_snapshot 'Overwrites the target', 'Yes, same result', 'Nothing', 'Not allowed'.\n"
            "  3. Same page, Write access for healing: username env:KIT_WRITE_USERNAME, password\n"
            "     env:KIT_WRITE_PASSWORD. Expect 'Write access verified'.\n"
            f"  4. Register Pipeline (or Pipelines > Open healing settings), each of the four: healing_enabled on,\n"
            f"     Allowed actions RETRY_FAILED_TASK, Approver ids {PRESENTER}.\n"
            f"  5. Register Pipeline, {SALES}, Declared check tasks: validate_daily_sales covers load_daily_sales.\n"
            f"Pipeline 1: {SALES} (run {run_ids.get(SALES)})\n"
            "  Failed Runs > Diagnose load_daily_sales. Expect NETWORK_CONNECTIVITY, rerun SAFE, AUTOMATABLE; the plan\n"
            "  clears load_daily_sales and validate_daily_sales. Tick every condition, Accept & fix, watch it reach\n"
            "  Healthy; verification says a declared check task succeeded (STATE_AND_DATA_CHECKS).\n"
            f"Pipelines 2-4: {CUSTOMER}, {FINANCE}, {INVENTORY}\n"
            "  Diagnose each. Expect no Accept & fix: a schema change, a missing connection and a killed process\n"
            "  need a person. Read the cards: do they name the column, the conn_id, the return code -9?\n"
            "  Do not clear, trigger or mark anything in Airflow yourself.\n"
            "When you have finished, type done here: the script checks real Airflow and the request log (exactly one\n"
            "real clear, of the sales load and its check; nothing else changed), then tears everything down.")


# ----------------------------------------------------------------------------- main


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m demo.live_test.run_etl_live")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--scripted", action="store_true", help="every step through the API, then the checks")
    mode.add_argument("--interactive", action="store_true", help="you do the steps in the UI on 127.0.0.1:8502")
    parser.add_argument("--keep", action="store_true", help="leave the containers running afterwards")
    parser.add_argument("--skip-build", action="store_true", help="reuse the existing agent image")
    args = parser.parse_args(argv)
    report = Report(TARGET)
    if shutil.which("docker") is None:
        print("Docker is not available; nothing was run.", file=sys.stderr)
        return 2
    for port in (8080, 8099, 8100) + ((8502,) if args.interactive else ()):
        if not port_free(port):
            print(f"port {port} on 127.0.0.1 is in use; stop whatever is using it first", file=sys.stderr)
            return 2
    compose = ["docker", "compose", "-p", TARGET.project, "-f", str(HERE / "docker-compose.etl.yml")]
    network = f"{TARGET.project}_default"
    reader = ("triage_reader", secrets.token_urlsafe(18))
    writer = ("triage_writer", secrets.token_urlsafe(18))
    stack_env = warehouse_env()
    agent: Agent | None = None
    try:
        if not args.skip_build:
            run(["docker", "build", "-q", "-t", IMAGE, str(REPO)], timeout=1800)
            report.step("agent image built from this checkout")
        run(compose + ["up", "-d"], env_names=stack_env, timeout=900)
        report.step("airflow 2.10.5 and the warehouse started")
        wait_for("airflow container", lambda: "standalone_admin_password" in run(
            ["docker", "exec", CONTAINER, "ls", "/opt/airflow"], check=False).stdout, 300)
        wait_for("airflow health", lambda: EtlOps(TARGET, CONTAINER).health_ok(), 600)
        ops = EtlOps(TARGET, CONTAINER)
        run(["docker", "exec", "-e", "TRIAGE_READER_PASSWORD", "-e", "TRIAGE_WRITER_PASSWORD", CONTAINER, "bash",
             "/opt/live_test/setup_users.sh"], env_names={"TRIAGE_READER_PASSWORD": reader[1],
                                                         "TRIAGE_WRITER_PASSWORD": writer[1]}, timeout=300)
        report.step("least-privilege users created", reader=reader[0], writer=writer[0])
        wait_for("the ETL DAGs parsed", lambda: all(ops.dag_ready(d) for d in ALL_DAGS), 300)

        def settled() -> dict[str, dict] | None:
            runs = ops.runs()
            done = len(runs) == len(ALL_DAGS) and all(r["state"] in ("success", "failed") for r in runs.values())
            return runs if done else None

        runs = wait_for("every pipeline to fail and the health check to succeed", settled, 900, interval=5)
        report.step("pipelines settled", runs={d: {"state": r["state"], "tis": {t: v["state"] for t, v in
                                                                                r["tis"].items()}}
                                               for d, r in runs.items()})
        for name, ok, detail in failure_checks(runs):
            report.check(name, ok, detail)
        report.data["runs"] = runs
        run_ids = {d: r["run_id"] for d, r in runs.items()}
        start_recorder(network, report)

        agent = Agent(network, "LIVE", reader, writer, "v1", None, rehearsal=True)
        agent.start()
        httpx.post(f"{RECORDER}/_recorder/reset", timeout=10)
        before = ops.all_task_instances()
        if args.scripted:
            s = Scripted(report, agent, run_ids)
            s.setup()
            s.sales()
            for dag in (CUSTOMER, FINANCE, INVENTORY):
                s.manual(dag)
            prefix = "scripted"
        else:
            agent.principal(PRESENTER, "ENGINEER,APPROVER,ADMIN", password=ask_presenter_password())
            run(["docker", "rm", "-f", UI_CONTAINER], check=False)
            run(["docker", "run", "-d", "--rm", "--name", UI_CONTAINER, "--network", network, "-p",
                 "127.0.0.1:8502:8501", "-e", f"TRIAGE_API_URL=http://{agent.name}:8000", "-e", "FORWARDED_ALLOW_IPS=", IMAGE, "streamlit", "run",
                 "frontend/streamlit_app.py", "--server.address", "0.0.0.0", "--server.port", "8501",
                 "--server.headless", "true", "--browser.gatherUsageStats", "false"])
            wait_for("the agent UI", lambda: httpx.get(f"{UI}/_stcore/health", timeout=3).status_code == 200, 120)
            report.step("LIVE agent and UI started", url=UI)
            wait_until_done(steps_message(run_ids))
            prefix = "interactive"
        after = ops.all_task_instances()
        log = recorded()
        report.data["requests"] = len(log)
        name, ok, detail = steps_check(log)
        if not ok:  # nothing was done, so nothing else can be judged: one plain failure instead of a list of them
            report.check(f"{prefix}: {name}", ok, detail)
            raise _NothingToCheck
        report.check(f"{prefix}: {SALES}: the failed run now succeeded in Airflow",
                     ops.run_state(SALES, run_ids[SALES]) == "success", ops.run_state(SALES, run_ids[SALES]))
        for dag in (CUSTOMER, FINANCE, INVENTORY):
            report.check(f"{prefix}: {dag}: still failed (nothing was retried)",
                         ops.run_state(dag, run_ids[dag]) == "failed", ops.run_state(dag, run_ids[dag]))
        for name, ok, detail in clear_checks(log, before, after, run_ids[SALES], reader[0], writer[0]):
            report.check(f"{prefix}: {name}", ok, detail)
        rows = warehouse_rows()
        report.check(f"{prefix}: the warehouse holds the loaded day (one row for 2026-01-01)",
                     rows.startswith("2026-01-01|250|") and len(rows.splitlines()) == 1, rows)
    except _NothingToCheck:
        pass
    except LiveRunError as exc:
        report.check("live run completed", False, str(exc))
    finally:
        if agent is not None:
            agent.stop()
        run(["docker", "rm", "-f", "triage-live-recorder", UI_CONTAINER], check=False)
        if not args.keep:
            try:
                run(compose + ["down", "-v"], env_names=stack_env, check=False, timeout=600)
            except subprocess.TimeoutExpired:
                pass
            left = run(["docker", "ps", "-a", "--filter", f"label=com.docker.compose.project={TARGET.project}",
                        "--format", "{{.Names}}"], check=False).stdout.split()
            report.check("teardown removed every container of this test", not left, left)
        path = save(report, result_path("interactive" if args.interactive else "scripted", report.started))
        print(f"[etl] {'ALL CHECKS PASSED' if report.ok else 'SOME CHECKS FAILED'}; results: "
              f"{path.relative_to(REPO)}", flush=True)
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
