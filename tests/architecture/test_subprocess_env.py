"""A-05: every test that starts a subprocess must hand it empty LLM keys.

Entry points call load_dotenv(), which never overrides a variable that is already set; tests/conftest.py blanks
the keys for this process, but a subprocess started with its own ``env=`` mapping does not inherit that. Without
explicit empty values a developer's local .env (with real keys) would reach the subprocess.
"""

import ast
from pathlib import Path

TESTS = Path(__file__).resolve().parents[1]
REQUIRED = {"ANTHROPIC_API_KEY", "OPENAI_API_KEY"}


def _calls_subprocess_with_env(tree: ast.AST) -> bool:
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr in {"run", "Popen", "call", "check_call", "check_output"}
                and isinstance(node.func.value, ast.Name) and node.func.value.id == "subprocess"
                and any(k.arg == "env" for k in node.keywords)):
            return True
    return False


def _blanked_keys(tree: ast.AST) -> set[str]:
    """Keys set to "" anywhere in the module (dict literals or .update(...) calls)."""
    blank: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            for k, v in zip(node.keys, node.values):
                if isinstance(k, ast.Constant) and isinstance(v, ast.Constant) and v.value == "":
                    blank.add(str(k.value))
    return blank


def test_every_subprocess_in_the_tests_gets_empty_llm_keys():
    offenders = []
    checked = 0
    for path in TESTS.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        if not _calls_subprocess_with_env(tree):
            continue
        checked += 1
        missing = REQUIRED - _blanked_keys(tree)
        if missing:
            offenders.append(f"{path.relative_to(TESTS)}: {sorted(missing)}")
    assert checked >= 2  # test_demos.py and test_servers_start.py
    assert not offenders, offenders
