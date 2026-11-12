"""The Databricks ETL demo for the owner's own Airflow (demo/databricks_etl, 2026-11-12).

Read as text and AST only: Airflow and the Databricks provider are not installed in the agent's environment, and the
agent never imports DAG code. These checks keep the demo honest about what the agent will see:
- the load step fails once (try 1) with a connection reset, before it writes anything, and succeeds when cleared;
- Airflow's own retry is off, so the failure stays failed instead of recovering by itself (which would be
  NO_ACTION_REQUIRED, not a plan);
- every write is an overwrite of the run's own date, so a rerun gives the same final state (the owner declares this;
  the agent does not take it from the code);
- the reachability check runs only after the load failed, in the same pool, and only reads (one GET to list jobs):
  it is the INFERRED cause-cleared evidence, never DIRECT;
- the DAG sets no Variable, triggers nothing and names no other DAG.
"""

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2] / "demo" / "databricks_etl"
DAG_FILE = ROOT / "dags" / "triage_dbx_etl.py"
NOTEBOOK = ROOT / "notebooks" / "triage_demo_etl.py"


def _dag_source() -> str:
    return DAG_FILE.read_text(encoding="utf-8")


def _calls(tree: ast.AST, name: str) -> list[ast.Call]:
    return [n for n in ast.walk(tree) if isinstance(n, ast.Call)
            and getattr(n.func, "id", getattr(n.func, "attr", None)) == name]


def _kw(call: ast.Call, key: str) -> ast.AST | None:
    return next((k.value for k in call.keywords if k.arg == key), None)


def _task_ids(tree: ast.AST) -> dict[str, ast.Call]:
    out = {}
    for call in ast.walk(tree):
        if isinstance(call, ast.Call):
            tid = _kw(call, "task_id")
            if isinstance(tid, ast.Constant):
                out[tid.value] = call
    return out


def test_both_files_parse_as_python():
    ast.parse(_dag_source())
    ast.parse(NOTEBOOK.read_text(encoding="utf-8"))


def test_the_dag_is_manual_with_airflow_retries_off():
    tree = ast.parse(_dag_source())
    dag = _calls(tree, "DAG")[0]
    assert _kw(dag, "dag_id").value == "triage_dbx_etl"
    assert isinstance(_kw(dag, "schedule"), ast.Constant) and _kw(dag, "schedule").value is None
    assert _kw(dag, "catchup").value is False and _kw(dag, "max_active_runs").value == 1
    assert re.search(r'"retries":\s*0\b', _dag_source())


def test_the_tasks_and_their_order():
    src = _dag_source()
    assert set(_task_ids(ast.parse(src))) == {"extract_orders", "transform_orders", "load_gold", "publish_summary",
                                              "check_databricks_reachable"}
    assert "extract_orders >> transform_orders >> load_gold >> publish_summary" in src
    assert "load_gold >> check_databricks_reachable" in src


def test_every_databricks_step_passes_the_try_number_and_run_date():
    tasks = _task_ids(ast.parse(_dag_source()))
    for tid in ("extract_orders", "transform_orders", "load_gold", "publish_summary"):
        assert getattr(tasks[tid].func, "id", None) == "DatabricksSubmitRunOperator", tid
    assert "{{ ti.try_number }}" in _dag_source() and "{{ ds }}" in _dag_source()


def test_the_reachability_check_runs_only_after_the_failure_and_only_reads():
    src = _dag_source()
    check = _task_ids(ast.parse(src))["check_databricks_reachable"]
    assert _kw(check, "trigger_rule").value == "one_failed"
    assert _kw(check, "pool").value == "default_pool"
    body = src[src.index("def databricks_reachable"):src.index("with DAG(")]
    assert ".list_jobs(" in body
    assert not re.search(r"\b(run_now|submit_run|cancel_run|delete|create|update|reset|repair)\w*\(", body)


def test_the_dag_sets_nothing_triggers_nothing_and_names_no_other_dag():
    tree = ast.parse(_dag_source())
    tree.body = tree.body[1:]  # the code itself: without the module docstring (ast.unparse drops comments)
    src = ast.unparse(tree)
    for forbidden in ("Variable.set", "TriggerDagRunOperator", "trigger_dag", "retail_pipeline", "ExternalTask"):
        assert forbidden not in src, forbidden


def test_the_load_fails_on_try_one_before_it_writes():
    nb = NOTEBOOK.read_text(encoding="utf-8")
    load = nb[nb.index('if STEP == "load"'):]
    load = load[:load.index("elif") if "elif" in load else len(load)]
    fault = load.index("raise ConnectionResetError")
    assert 'TRY_NUMBER == "1"' in load[:fault]
    assert ".write" not in load[:fault] and "INSERT" not in load[:fault].upper()


def test_every_write_overwrites_only_the_runs_own_date():
    nb = NOTEBOOK.read_text(encoding="utf-8")
    writes = re.findall(r"\.mode\(\"(\w+)\"\)", nb)
    assert writes and set(writes) == {"overwrite"}
    assert nb.count(".option(\"replaceWhere\"") == len(writes)
    assert "append" not in nb.lower()
