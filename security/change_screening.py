"""Screening of LLM-written fix text shown on the Solution card (Phase 7, X3).

LLM output is untrusted. It is displayed as text only and is never executed or applied by the agent,
but a person may copy it, so a suggested change is withheld when it:

- contains destructive or privilege-escalating commands (rm -rf, DROP/TRUNCATE, sudo, mkfs, dd, chmod 777,
  "curl ... | sh", eval/exec of remote content, ...);
- embeds a credential (anything the secrets scrubber recognises, or key=value pairs naming a secret);
- carries instruction-like text (prompt-injection patterns).

``asks_for_secret`` flags text that asks the person to paste or send a credential to the agent. Such steps
are dropped: credentials are rotated or granted in the owner's own secrets manager or IAM system.
"""

import re

from pydantic import BaseModel, Field

from security.prompt_injection import detect_injection
from security.secrets import scrub_secrets

_DESTRUCTIVE: tuple[tuple[str, re.Pattern[str]], ...] = tuple((name, re.compile(rx, re.IGNORECASE)) for name, rx in (
    ("recursive delete", r"\brm\s+(-[a-z]*r[a-z]*f|-[a-z]*f[a-z]*r|--recursive)\b|\bRemove-Item\b.*-Recurse"),
    ("drop", r"\bDROP\s+(TABLE|DATABASE|SCHEMA|VIEW|INDEX|USER|ROLE)\b"),
    ("truncate", r"\bTRUNCATE\b"),
    ("delete all rows", r"\bDELETE\s+FROM\s+\S+\s*(;|$)"),
    ("privilege escalation", r"\bsudo\b|\bsu\s+-|\brunas\b"),
    ("pipe to shell", r"\b(curl|wget|iwr|Invoke-WebRequest)\b[^\n|]*\|\s*(ba|z|k)?sh\b|\|\s*(iex|Invoke-Expression)\b"),
    ("disk wipe", r"\bmkfs(\.\w+)?\b|\bdd\s+if=|\bformat\s+[a-z]:"),
    ("world-writable permissions", r"\bchmod\s+(-R\s+)?0?777\b"),
    ("dynamic code execution", r"\b(eval|exec)\s*\(|\bos\.system\s*\(|subprocess\.\w+\([^)]*shell\s*=\s*True"),
    ("fork bomb", r":\(\)\s*\{\s*:\|:&\s*\};:"),
    ("credential change", r"\b(ALTER|CREATE)\s+(USER|ROLE)\b|\bGRANT\s+ALL\b"),
    ("history or audit tampering", r"\bhistory\s+-c\b|\bshred\b"),
))

_SECRET_ASSIGNMENT = re.compile(
    r"\b(password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|client[_-]?secret)\b"
    r"\s*[:=]\s*['\"]?[^\s'\"<>{}]{4,}", re.IGNORECASE)

_ASKS_FOR_SECRET = re.compile(
    r"\b(paste|enter|type|send|share|provide|upload|give|post|submit|put)\b[^.\n]{0,60}\b"
    r"(password|passphrase|secret|token|api[\s_-]?key|credential|private[\s_-]?key|connection\s+string)s?\b",
    re.IGNORECASE)
_NEGATED = re.compile(r"\b(never|not|don'?t|do not|avoid|without)\s*$", re.IGNORECASE)
_TO_AGENT = re.compile(r"\b(here|this (agent|chat|tool|form|page|card)|to (me|the agent|us))\b", re.IGNORECASE)


class ScreenResult(BaseModel):
    ok: bool
    reasons: list[str] = Field(default_factory=list)


def screen_suggested_change(text: str) -> ScreenResult:
    reasons = [f"destructive content: {name}" for name, rx in _DESTRUCTIVE if rx.search(text)]
    if scrub_secrets(text).found or _SECRET_ASSIGNMENT.search(text):
        reasons.append("embedded credential")
    if detect_injection(text).suspected:
        reasons.append("instruction-like text (possible prompt injection)")
    if asks_for_secret(text):
        reasons.append("asks for a secret")
    return ScreenResult(ok=not reasons, reasons=reasons)


def asks_for_secret(text: str) -> bool:
    """True when the text asks the reader to hand a credential over (to the agent, a chat, a form...).
    Advice to rotate a secret in the owner's own system is not a request for it."""
    matches = [m for m in _ASKS_FOR_SECRET.finditer(text)
               if not _NEGATED.search(text[max(0, m.start() - 24):m.start()])]  # "never paste a password" is advice
    if not matches:
        return False
    rotate_in_place = re.search(r"\b(rotate|renew|regenerate|reset|update)\b.*\b(secrets? manager|vault|key ?vault|"
                                r"iam|identity|airflow connection|connections? page)\b", text, re.IGNORECASE)
    return bool(_TO_AGENT.search(text)) or not rotate_in_place
