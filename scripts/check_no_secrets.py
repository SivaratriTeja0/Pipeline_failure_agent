"""Fail if a tracked file contains something that looks like a real secret (Phase 8, Y2).

    python scripts/check_no_secrets.py          # scans `git ls-files`; exit 1 and a list of findings if any

Detects: LLM / cloud / SaaS API keys (Anthropic, OpenAI, AWS, GitHub, Slack, Google), private-key blocks, JWTs,
Fernet-shaped keys, Slack webhook URLs, and password/secret/token/key assignments with a literal value.
Findings print the file, line and kind, never the matched value.

Deliberate test data is allowed only when it is obviously fake: the value contains a marker such as
``PLANTED``, ``FAKE``, ``example``, ``dummy``, ``not-a-real`` or ``not-a-secret``, the line carries the
pragma ``check-no-secrets: allow`` with a reason, or ``scripts/secret_scan_allowlist.txt`` accepts that kind of
finding in that file (for formats without comments, such as JSON fixtures), again with a reason. ``.env.example`` must hold placeholders only: every variable
whose name looks secret must be empty.
"""

import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PRAGMA = "check-no-secrets: allow"
FAKE_MARKERS = ("planted", "fake", "example", "dummy", "not-a-real", "not-a-secret", "placeholder", "redacted",
                "changeme", "xxxx", "<", "${", "env:", "test-only", "demo-only")
SKIP_SUFFIXES = {".png", ".jpg", ".jpeg", ".gif", ".ico", ".pdf", ".whl", ".zip", ".gz", ".db", ".sqlite"}
SECRET_NAME = re.compile(r"(PASSWORD|PASSWD|SECRET|API_KEY|ACCESS_KEY|PRIVATE_KEY|ENCRYPTION_KEY|WEBHOOK_URL|"
                         r"(?:^|_)TOKEN$)")
ALLOWLIST = REPO / "scripts" / "secret_scan_allowlist.txt"
IDENTIFIER = re.compile(r"[A-Z][A-Z0-9_]*")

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
            if (PRAGMA in line or _looks_fake(value) or _looks_fake(line) or (rel, kind) in allowed
                    or (kind == "secret assignment" and IDENTIFIER.fullmatch(value))):
                continue
            findings.append((rel, line_no, kind))
    return findings


def check_env_example(text: str) -> list[tuple[str, int, str]]:
    findings = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        m = re.match(r"\s*([A-Z0-9_]+)=(\S*)", line)
        if m and SECRET_NAME.search(m.group(1)) and m.group(2) and not m.group(2).startswith("#"):
            findings.append((".env.example", line_no, f"{m.group(1)} has a value (placeholders only)"))
    return findings


def main() -> int:
    findings: list[tuple[str, int, str]] = []
    allowed = load_allowlist()
    scanned = 0
    for path in tracked_files():
        if path.suffix.lower() in SKIP_SUFFIXES or not path.is_file():
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        rel = path.relative_to(REPO).as_posix()
        if rel == "scripts/check_no_secrets.py":
            continue  # the patterns themselves
        scanned += 1
        findings += scan_text(rel, text, allowed)
        if rel == ".env.example":
            findings += check_env_example(text)
    for rel, line_no, kind in sorted(set(findings)):
        print(f"{rel}:{line_no}: possible secret ({kind})")
    print(f"check_no_secrets: {scanned} tracked files scanned, {len(set(findings))} finding(s)")
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
