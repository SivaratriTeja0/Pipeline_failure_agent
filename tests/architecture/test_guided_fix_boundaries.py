"""Phase 7 adds no new way to execute (X4, X7): the guided-fix code can read, explain and route to the
existing authenticated approve endpoint, nothing more."""

import ast

from actions.registry import ACTION_REGISTRY
from tests.architecture import scanner as sc

PHASE7_MODULES = (
    "api/connections.py", "core/remediation/solution_card.py", "core/remediation/progress.py",
    "core/remediation/fix_confirmation.py", "core/onboarding.py", "core/models/guided.py", "agent/solution.py",
    "security/secret_store.py", "security/url_safety.py", "security/change_screening.py",
    "adapters/airflow/safe_http.py",
)
EXECUTION_NAMES = {"execute", "execute_approved", "dispatch", "reconcile_on_startup", "clear_task_instances"}


def _calls(tree: ast.AST) -> set[str]:
    return {node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
            for node in ast.walk(tree) if isinstance(node, ast.Call)}


def test_phase7_modules_cannot_reach_the_executor_or_dispatch():
    problems = []
    for rel in PHASE7_MODULES:
        path = sc.REPO_ROOT / rel
        tree = ast.parse(path.read_text(encoding="utf-8"))
        problems += [f"{rel}: {p}" for p in sc.forbidden_import_violations(sc.imports_of(path), ("actions.executor",))]
        problems += [f"{rel}: calls {name}()" for name in _calls(tree) & EXECUTION_NAMES]
    assert problems == []


def test_executor_entry_points_exist_only_in_the_orchestrator():
    problems = []
    for path in sc.all_source_files():
        rel = path.relative_to(sc.REPO_ROOT).as_posix()
        if rel.startswith(("actions/", "tests/")) or rel == "api/orchestrator.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        hits = _calls(tree) & {"execute_approved", "reconcile_on_startup", "HealingExecutor"}
        problems += [f"{rel}: {sorted(hits)}"] if hits else []
    assert problems == []


def test_routes_execute_only_from_the_approve_endpoint():
    tree = ast.parse((sc.REPO_ROOT / "api/routes.py").read_text(encoding="utf-8"))
    functions = {node.name: node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
    executing = sorted(name for name, fn in functions.items() if "execute" in _calls(fn) and name != "create_app")
    assert executing == ["execute_in_background"]
    scheduling = sorted(name for name, fn in functions.items()
                        if any(isinstance(n, ast.Name) and n.id == "execute_in_background" for n in ast.walk(fn))
                        and name not in ("create_app", "execute_in_background"))
    assert scheduling == ["approve"]


def test_still_exactly_two_actions():
    assert sorted(ACTION_REGISTRY.names()) == ["RETRY_FAILED_DAG_RUN", "RETRY_FAILED_TASK"]


def test_the_ui_accept_button_posts_only_to_the_cards_approve_endpoint():
    tree = ast.parse((sc.REPO_ROOT / "frontend/streamlit_app.py").read_text(encoding="utf-8"))
    dialog = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == "accept_dialog")
    posts = [c for c in ast.walk(dialog) if isinstance(c, ast.Call) and getattr(c.func, "id", "") == "call"
             and isinstance(c.args[0], ast.Attribute) and c.args[0].attr == "post"]
    assert len(posts) == 1
    assert "primary_action" in ast.unparse(posts[0].args[1]) and "endpoint" in ast.unparse(posts[0].args[1])
    source = (sc.REPO_ROOT / "frontend/streamlit_app.py").read_text(encoding="utf-8")
    assert "/execute" not in source and "clearTaskInstances" not in source
