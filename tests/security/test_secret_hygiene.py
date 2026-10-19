"""Phase 8, Y2: secret hygiene. Ignore rules, the tracked-file secret scan, example encryption keys, the key
generator's warning, and .env startup warnings (names only, never values)."""

import importlib.util
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from api.cli import KEY_WARNING
from api.cli import main as cli_main
from core.env_hygiene import env_file_warnings
from security.secret_store import DOCUMENTED_EXAMPLE_KEYS, SecretStore, SecretStoreError

REPO = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("check_no_secrets", REPO / "scripts" / "check_no_secrets.py")
scanner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(scanner)

MUST_BE_IGNORED = [".env", ".env.compose", ".env.local", "demo/live_test/.env", "triage.db", "data/run.db-wal",
                   "local.sqlite", "local.sqlite3", "local.sqlite-journal", "my.pem", "deploy.key", "airflow.token",
                   "evaluation/results/live_anthropic_2026-10-12_1200.json",
                   "evaluation/results/live_openai_2026-01-01_0000.json", ".streamlit/secrets.toml", "cert.p12"]


def _git_repo() -> bool:
    return shutil.which("git") is not None and (REPO / ".git").exists()


@pytest.mark.skipif(not _git_repo(), reason="not a git checkout")
@pytest.mark.parametrize("path", MUST_BE_IGNORED)
def test_secret_and_local_data_paths_are_git_ignored(path):
    result = subprocess.run(["git", "check-ignore", "-q", "--no-index", path], cwd=REPO)
    assert result.returncode == 0, f"{path} is not ignored by .gitignore"


@pytest.mark.skipif(not _git_repo(), reason="not a git checkout")
@pytest.mark.parametrize("path", [".env.example", "evaluation/results/latest.json", "README.md"])
def test_templates_and_mock_results_are_not_ignored(path):
    assert subprocess.run(["git", "check-ignore", "-q", "--no-index", path], cwd=REPO).returncode == 1


@pytest.mark.skipif(not _git_repo(), reason="not a git checkout")
def test_tracked_files_contain_no_secrets():
    result = subprocess.run([sys.executable, str(REPO / "scripts" / "check_no_secrets.py")], cwd=REPO,
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stdout
    assert "0 finding(s)" in result.stdout


# Realistic-looking values are assembled at runtime so that this file itself never contains one.
_A = "".join(chr(c) for c in range(ord("a"), ord("a") + 20)) + "Q7x9Z2"
REAL_LOOKING = {
    "Anthropic API key": "sk-" + "ant-api03-" + _A,
    "OpenAI API key": "sk-" + "proj-" + _A,
    "AWS access key id": "AKIA" + "Q" * 8 + "7" * 8,
    "GitHub token": "ghp" + "_" + _A + "0123456789",
    "private key block": "-----BEGIN " + "RSA PRIVATE KEY-----",
    "Fernet-shaped key": "k = " + "Zm9v" * 10 + "abc=",
    "secret assignment": 'db_password = "' + "Tr0ub4dor3x" + '"',
    "secret in env assignment": "AIRFLOW_WRITE_PASSWORD=" + "Tr0ub4dor3x",
}


@pytest.mark.parametrize("kind", sorted(REAL_LOOKING))
def test_scanner_flags_real_looking_secrets(kind):
    findings = scanner.scan_text("src/app.py", REAL_LOOKING[kind] + "\n")
    assert kind in {k for _, _, k in findings}


@pytest.mark.parametrize("line", [
    'db_password = "' + "PLANTED-for-tests" + '"',
    'api_key = "' + "example-key-value" + '"',
    "AIRFLOW_WRITE_PASSWORD=env:AIRFLOW_PW",
    'ROLE = "PASSWORD_CHANGED"',
])
def test_scanner_accepts_obvious_placeholders(line):
    assert scanner.scan_text("tests/x.py", line + "\n") == []


# ---------------------------------------------------------------- the allow pragma (decided 2026-10-19)
_BARE = 'password = "' + "Tr0ub4dor3x" + '"'
_PRAGMA = "check-no-" + "secrets: allow"  # assembled, so this file itself carries no pragma
_MARKED = _BARE + f"  # {_PRAGMA} (fixture)"
_LISTED = "tests/security/test_webhook.py"


def test_the_pragma_is_honored_only_in_the_named_test_files():
    assert _LISTED in scanner.PRAGMA_FILES
    assert scanner.scan_text(_LISTED, _MARKED + "\n") == []
    assert scanner.scan_text("tests/x.py", _MARKED + "\n") != []  # same line, unnamed file: flagged
    assert scanner.scan_text("src/app.py", _MARKED + "\n") != []
    assert all(rel.startswith("tests/") for rel in scanner.PRAGMA_FILES)


def test_the_same_value_without_the_pragma_is_flagged():
    assert scanner.scan_text(_LISTED, _BARE + "\n") != []


def test_pragma_counts_are_pinned_per_file():
    assert scanner.PRAGMA_FILES["tests/security/test_code_secret_scrub.py"] == 3
    assert scanner.PRAGMA_FILES["tests/integration/test_dag_code_evidence.py"] == 3
    one = f"x = 1  # {_PRAGMA} (a)\n"
    assert scanner.pragma_count_findings({_LISTED: one * scanner.PRAGMA_FILES[_LISTED]}) == []
    assert scanner.pragma_count_findings({_LISTED: one * (scanner.PRAGMA_FILES[_LISTED] + 1)})  # one more: finding
    assert scanner.pragma_count_findings({"tests/x.py": one})  # any use in an unnamed file: finding
    assert scanner.pragma_count_findings({"tests/x.py": "x = 1\n"}) == []


@pytest.mark.skipif(not _git_repo(), reason="not a git checkout")
def test_every_pinned_count_matches_the_tracked_files():
    counts = {}
    out = subprocess.run(["git", "grep", "-c", "-E", r"#\s*check-no-secrets: allow", "--", ".",
                          ":!scripts/check_no_secrets.py"], cwd=REPO, capture_output=True, text=True).stdout
    for line in out.splitlines():
        rel, _, n = line.rpartition(":")
        counts[rel] = int(n)
    assert counts == scanner.PRAGMA_FILES


def test_scanner_reports_location_and_kind_but_never_the_value(capsys, monkeypatch, tmp_path):
    leaky = tmp_path / "leaky.py"
    leaky.write_text(REAL_LOOKING["secret in env assignment"] + "\n", encoding="utf-8")
    monkeypatch.setattr(scanner, "REPO", tmp_path)
    monkeypatch.setattr(scanner, "tracked_files", lambda: [leaky])
    assert scanner.main() == 1
    out = capsys.readouterr().out
    assert "leaky.py:1: possible secret (secret in env assignment)" in out and "Tr0ub4dor3x" not in out


def test_env_example_may_hold_placeholders_only():
    assert scanner.check_env_example((REPO / ".env.example").read_text(encoding="utf-8")) == []
    bad = scanner.check_env_example("OPENAI_API_KEY=" + "abc123def\nMAX_LLM_INPUT_TOKENS=50000\n")
    assert [kind for _, _, kind in bad] == ["OPENAI_API_KEY has a value (placeholders only)"]


# ----------------------------------------------------------------------------- encryption key


def test_startup_refuses_a_documented_example_encryption_key():
    for key in DOCUMENTED_EXAMPLE_KEYS:
        with pytest.raises(SecretStoreError, match="published example value"):
            SecretStore(key, {})


def test_no_tracked_document_carries_an_unlisted_sample_key():
    fernet = re.compile(r"(?<![A-Za-z0-9_-])[A-Za-z0-9_-]{43}=(?![A-Za-z0-9_=-])")
    docs = [REPO / name for name in ("README.md", "SPEC.md", "CLAUDE.md", ".env.example")]
    docs += sorted((REPO / "docs").glob("*.md"))
    for doc in docs:
        for match in fernet.findall(doc.read_text(encoding="utf-8")):
            assert match in DOCUMENTED_EXAMPLE_KEYS, f"{doc.name} shows a sample key; remove it"


def test_generate_secrets_key_prints_a_fresh_key_and_the_storage_warning(capsys):
    keys = []
    for _ in range(2):
        assert cli_main(["generate-secrets-key"]) == 0
        captured = capsys.readouterr()
        keys.append(captured.out.strip())
        assert "store it only in your secrets manager or in .env" in captured.err.lower()
        assert keys[-1] not in captured.err  # the key goes to stdout only
    assert keys[0] != keys[1] and not set(keys) & DOCUMENTED_EXAMPLE_KEYS
    for key in keys:
        assert SecretStore(key, {}).can_encrypt
    assert "never in Git" in KEY_WARNING


# ----------------------------------------------------------------------------- .env warnings


def _env(tmp_path, text, example="ALPHA=\nBETA=\n"):
    (tmp_path / ".env.example").write_text(example, encoding="utf-8")
    env = tmp_path / ".env"
    env.write_text(text, encoding="utf-8")
    return env


def test_world_readable_env_warns_on_posix(tmp_path):
    env = _env(tmp_path, "ALPHA=1\n")
    assert any("readable by every user" in w for w in env_file_warnings(env, mode=0o100644, posix=True))
    assert env_file_warnings(env, mode=0o100600, posix=True) == []
    assert env_file_warnings(env, mode=0o100644, posix=False) == []  # Windows modes do not reflect ACLs


def test_placeholder_and_unknown_settings_warn_by_name_only(tmp_path):
    secret_value = "v" + "eryRealValue123"
    env = _env(tmp_path, f"ALPHA=changeme\nBETA=<your-key>\nBTEA={secret_value}\n# GAMMA=x\n")
    warnings = env_file_warnings(env, mode=0o100600, posix=True)
    assert any(w.startswith("ALPHA ") and "placeholder" in w for w in warnings)
    assert any(w.startswith("BETA ") and "placeholder" in w for w in warnings)
    assert any(w.startswith("BTEA ") and "not a setting this application reads" in w for w in warnings)
    assert not any("GAMMA" in w for w in warnings)
    assert not any(secret_value in w or "changeme" in w for w in warnings)


def test_clean_env_has_no_warnings(tmp_path):
    assert env_file_warnings(_env(tmp_path, "ALPHA=1\nBETA='two words'\n"), mode=0o100600, posix=True) == []
