"""Fail if a tracked file contains something that looks like a real secret (Phase 8, Y2).

    python scripts/check_no_secrets.py          # scans `git ls-files`; exit 1 and a list of findings if any
    python scripts/check_no_secrets.py --env-file .env PATH...   # exactly these files (e.g. before a first commit),
                                                # plus any value of a secret-named .env variable, reported by name

Detects: LLM / cloud / SaaS API keys (Anthropic, OpenAI, AWS, GitHub, Slack, Google), private-key blocks, JWTs,
Fernet-shaped keys, Slack webhook URLs, and password/secret/token/key assignments with a literal value.
Findings print the file, line and kind, never the matched value.

Deliberate test data is allowed only when it is obviously fake: the value contains a marker such as
``PLANTED``, ``FAKE``, ``example``, ``dummy``, ``not-a-real`` or ``not-a-secret``, the line carries the
pragma ``check-no-secrets: allow`` with a reason in one of the test files named in PRAGMA_FILES (where the number of
pragmas per file is pinned, so a new one is a finding until reviewed and added), or
``scripts/secret_scan_allowlist.txt`` accepts that kind of
finding in that file (for formats without comments, such as JSON fixtures), again with a reason. ``.env.example`` must hold placeholders only: every variable
whose name looks secret must be empty.
"""

import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PRAGMA = "check-no-secrets: allow"
PRAGMA_COMMENT = re.compile(r"#\s*check-no-secrets: allow")
# The only files where the pragma is honored, each with its exact number of pragma comments (decided 2026-10-19).
# Any other use, or a different count, is a finding: a new pragma needs review and an entry here.
PRAGMA_FILES = {
    "tests/integration/test_airflow_links.py": 2,
    "tests/integration/test_category_guidance.py": 1,
    "tests/integration/test_dag_code_evidence.py": 3,
    "tests/integration/test_guided_fix.py": 3,
    "tests/security/test_code_secret_scrub.py": 3,
    "tests/security/test_end_to_end_security.py": 2,
    "tests/security/test_masking.py": 3,
    "tests/security/test_webhook.py": 1,
    "tests/security/test_write_access_check.py": 1,
    "tests/security/test_write_credential_guards.py": 5,
}
FAKE_MARKERS = ("planted", "fake", "example", "dummy", "not-a-real", "not-a-secret", "placeholder", "redacted",
                "changeme", "xxxx", "<", "${", "env:", "test-only", "demo-only")
SKIP_SUFFIXES = {".png", ".jpg", ".jpeg", ".gif", ".ico", ".pdf", ".whl", ".zip", ".gz", ".db", ".sqlite"}
SECRET_NAME = re.compile(r"(PASSWORD|PASSWD|SECRET|API_KEY|ACCESS_KEY|PRIVATE_KEY|ENCRYPTION_KEY|WEBHOOK_URL|"
                         r"(?:^|_)TOKEN$)")
ALLOWLIST = REPO / "scripts" / "secret_scan_allowlist.txt"
IDENTIFIER = re.compile(r"[A-Z][A-Z0-9_]*")
# NAME=$OTHER or NAME=${OTHER}: the value comes from another variable; a literal that merely contains a $ still counts
SHELL_REFERENCE = re.compile(r"\$\{?[A-Za-z_][A-Za-z0-9_]*\}?")
ENV_VALUE_MIN = 6  # shorter .env values are not searched for (too likely to occur by chance)

# (kind, pattern, group holding the value or 0 for the whole match)
PATTERNS: tuple[tuple[str, re.Pattern[str], int], ...] = (
    ("private key block", re.compile(r"-----BEGIN (?:[A-Z]+ )?PRIVATE KEY-----"), 0),
    ("Anthropic API key", re.compile(r"\bsk-ant-[A-Za-z0-9_-]{20,}"), 0),
    ("OpenAI API key", re.compile(r"\bsk-(?:proj-|svcacct-|admin-)?[A-Za-z0-9_-]{20,}"), 0),
    ("AWS access key id", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"), 0),
    ("GitHub token", re.compile(r"\bgh[pousr]_[A-Za-z0-9]{36,}\b"), 0),
    ("Slack token", re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}"), 0),
    ("Slack webhook URL", re.compile(r"https://hooks\.slack\.com/services/[A-Za-z0-9/_-]{20,}"), 0),
    ("Google API key", re.compile(r"\bAIza[0-9A-Za-z_-]{35}\b"), 0),
    ("JWT", re.compile(r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}"), 0),
    ("Fernet-shaped key", re.compile(r"(?<![A-Za-z0-9_-])[A-Za-z0-9_-]{43}=(?![A-Za-z0-9_=-])"), 0),
    # NAME = "literal" / NAME: 'literal' / "name": "literal" (code, JSON, YAML)
    ("secret assignment", re.compile(
        r"""(?i)["']?\b([A-Z0-9_]*(?:password|passwd|secret|api[_-]?key|access[_-]?key|private[_-]?key|"""
        r"""auth[_-]?token|bearer[_-]?token|encryption[_-]?key)[A-Z0-9_]*)\b["']?\s*[:=]\s*["']([^"'\s]{6,})["']"""), 2),
    # NAME=value in env files and shell (unquoted)
    ("secret in env assignment", re.compile(
        r"""(?m)^\s*(?:export\s+)?([A-Z0-9_]*(?:PASSWORD|SECRET|API_KEY|ACCESS_KEY|PRIVATE_KEY|_TOKEN|"""
        r"""ENCRYPTION_KEY)[A-Z0-9_]*)=([^\s#'"()]{6,})$"""), 2),
)


def tracked_files() -> list[Path]:
    out = subprocess.run(["git", "ls-files", "-z"], cwd=REPO, capture_output=True, check=True).stdout
    return [REPO / name for name in out.decode("utf-8").split("\0") if name]


def _looks_fake(value: str) -> bool:
    lowered = value.lower()
    return any(marker in lowered for marker in FAKE_MARKERS)


def load_allowlist() -> set[tuple[str, str]]:
    """Lines ``path | kind | reason``: that kind of finding is accepted in that file (a reason is required)."""
    allowed: set[tuple[str, str]] = set()
    if ALLOWLIST.is_file():
        for line in ALLOWLIST.read_text(encoding="utf-8").splitlines():
            if line.strip() and not line.lstrip().startswith("#"):
                parts = [part.strip() for part in line.split("|")]
                if len(parts) == 3 and all(parts):
                    allowed.add((parts[0], parts[1]))
    return allowed


def scan_text(rel: str, text: str, allowed: set[tuple[str, str]] = frozenset()) -> list[tuple[str, int, str]]:
    findings: list[tuple[str, int, str]] = []
    lines = text.splitlines()
    for kind, pattern, group in PATTERNS:
        for match in pattern.finditer(text):
            line_no = text.count("\n", 0, match.start()) + 1
            line = lines[line_no - 1] if line_no - 1 < len(lines) else ""
            value = match.group(group)
            if ((PRAGMA in line and rel in PRAGMA_FILES) or _looks_fake(value) or _looks_fake(line)
                    or (rel, kind) in allowed
                    or (kind == "secret assignment" and IDENTIFIER.fullmatch(value))
                    or (kind == "secret in env assignment" and SHELL_REFERENCE.fullmatch(value))):
                continue
            findings.append((rel, line_no, kind))
    return findings


def pragma_count_findings(texts: dict[str, str]) -> list[tuple[str, int, str]]:
    """A file whose number of pragma comments differs from its pin in PRAGMA_FILES (0 for unnamed files)."""
    findings = []
    for rel, text in texts.items():
        used = sum(1 for line in text.splitlines() if PRAGMA_COMMENT.search(line))
        pinned = PRAGMA_FILES.get(rel, 0)
        if used != pinned:
            findings.append((rel, 0, f"check-no-secrets pragma used {used} time(s), pinned at {pinned}"))
    return findings


def check_env_example(text: str) -> list[tuple[str, int, str]]:
    findings = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        m = re.match(r"\s*([A-Z0-9_]+)=(\S*)", line)
        if m and SECRET_NAME.search(m.group(1)) and m.group(2) and not m.group(2).startswith("#"):
            findings.append((".env.example", line_no, f"{m.group(1)} has a value (placeholders only)"))
    return findings


def env_secret_values(env_file: Path) -> dict[str, str]:
    """Values of the secret-named variables (SECRET_NAME) in an env file, at least ENV_VALUE_MIN long. Switches such
    as HEALING_EXECUTION_MODE=DRY_RUN are not secrets and are not searched for. Values are never printed."""
    values: dict[str, str] = {}
    for line in env_file.read_text(encoding="utf-8").splitlines():
        m = re.match(r"\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$", line)
        if not m or not SECRET_NAME.search(m.group(1).upper()):
            continue
        value = m.group(2).strip().strip("'\"")
        if len(value) >= ENV_VALUE_MIN:
            values[m.group(1)] = value
    return values


def env_value_findings(rel: str, text: str, values: dict[str, str]) -> list[tuple[str, int, str]]:
    return [(rel, line_no, f".env value of {name}")
            for line_no, line in enumerate(text.splitlines(), start=1)
            for name, value in values.items() if value in line]


def _relative(path: Path) -> str:
    try:
        return path.resolve().relative_to(REPO).as_posix()
    except ValueError:
        return path.as_posix()


def main(argv: list[str] | None = None) -> int:
    """No paths: every tracked file. With paths: exactly those files, tracked or not (a commit gate for new files).
    --env-file also reports any line holding the value of a secret-named variable from that file, by name only."""
    import argparse

    parser = argparse.ArgumentParser(prog="python scripts/check_no_secrets.py")
    parser.add_argument("paths", nargs="*", type=Path)
    parser.add_argument("--env-file", type=Path, help="also find values of its secret-named variables (names only)")
    args = parser.parse_args([] if argv is None else argv)
    findings: list[tuple[str, int, str]] = []
    allowed = load_allowlist()
    env_values = env_secret_values(args.env_file) if args.env_file else {}
    scanned = 0
    for path in args.paths or tracked_files():
        if path.suffix.lower() in SKIP_SUFFIXES or not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        rel = _relative(path)
        if rel == "scripts/check_no_secrets.py":
            continue  # the patterns themselves
        scanned += 1
        findings += scan_text(rel, text, allowed)
        findings += pragma_count_findings({rel: text})
        findings += env_value_findings(rel, text, env_values)
        if rel == ".env.example":
            findings += check_env_example(text)
    for rel, line_no, kind in sorted(set(findings)):
        print(f"{rel}:{line_no}: {kind}" if kind.startswith("check-no-secrets pragma")
              else f"{rel}:{line_no}: possible secret ({kind})")
    what = "file(s)" if args.paths else "tracked files"
    print(f"check_no_secrets: {scanned} {what} scanned, {len(set(findings))} finding(s)")
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
