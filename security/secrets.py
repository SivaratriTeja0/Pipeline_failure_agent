"""Deterministic secret scrubbing (spec Part M). Runs before any LLM call.

Covers private keys, JWTs, bearer/basic auth headers, AWS access keys and secrets,
credentials in connection strings, and key=value assignments for password/token/secret/key.
"""

import os
import re
from collections import Counter
from collections.abc import Mapping

from pydantic import BaseModel, Field


def _redacted(kind: str) -> str:
    return f"<SECRET_REDACTED:{kind}>"


_KV_NAMES = (
    r"password|passwd|pwd|secret|client_secret|api[_-]?key|apikey|access[_-]?token|auth[_-]?token"
    r"|refresh[_-]?token|token|private[_-]?key|aws_secret_access_key|secret[_-]?key|sas[_-]?token"
)

# Order matters: most specific first.
_RULES: tuple[tuple[str, re.Pattern[str], str | None], ...] = (
    (
        "PRIVATE_KEY",
        re.compile(
            r"-----BEGIN (?:[A-Z ]+ )?PRIVATE KEY-----.*?-----END (?:[A-Z ]+ )?PRIVATE KEY-----",
            re.DOTALL,
        ),
        None,
    ),
    ("JWT", re.compile(r"\beyJ[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{5,}\b"), None),
    (
        "AUTH_HEADER",
        re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9\-._~+/]{8,}=*"),
        r"\1 " + _redacted("AUTH_HEADER"),
    ),
    ("AWS_ACCESS_KEY", re.compile(r"\b(?:AKIA|ASIA|AGPA|AIDA|AROA)[0-9A-Z]{16}\b"), None),
    # LLM provider API keys (Anthropic sk-ant-..., OpenAI sk-... / sk-proj-...), anywhere in text.
    ("LLM_API_KEY", re.compile(r"\bsk-[A-Za-z0-9][A-Za-z0-9_-]{19,}"), None),
    (
        "CONNECTION_STRING",
        re.compile(r"(?i)\b([a-z][a-z0-9+.\-]*://[^\s:/@]+):([^\s@/]+)@"),
        r"\1:" + _redacted("CONNECTION_STRING") + "@",
    ),
    (
        "KEY_VALUE",
        re.compile(
            rf"(?i)\b({_KV_NAMES})(\s*[:=]\s*|\"\s*:\s*\"|'\s*:\s*')(\"[^\"]*\"|'[^']*'|[^\s,;&\"'}}]+)"
        ),
        r"\1\2" + _redacted("KEY_VALUE"),
    ),
)


class ScrubResult(BaseModel):
    text: str
    findings: dict[str, int] = Field(default_factory=dict)

    @property
    def found(self) -> bool:
        return bool(self.findings)


def scrub_secrets(text: str) -> ScrubResult:
    counts: Counter[str] = Counter()
    out = text
    for kind, pattern, replacement in _RULES:
        repl = replacement if replacement is not None else _redacted(kind)
        out, n = pattern.subn(repl, out)
        if n:
            counts[kind] += n
    return ScrubResult(text=out, findings=dict(counts))


# Environment variables whose values are secrets. Their configured values are redacted from logs, error
# messages and anything else shown to people (Phase 8, Y1 / Y2). Values shorter than 8 characters are not
# redacted, to avoid mangling ordinary words (such short values are not real secrets anyway).
SECRET_ENV_NAMES = ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "WEBHOOK_SECRET", "SECRETS_ENCRYPTION_KEY",
                    "AIRFLOW_READ_PASSWORD", "AIRFLOW_READ_TOKEN", "AIRFLOW_WRITE_PASSWORD", "AIRFLOW_WRITE_TOKEN",
                    "NOTIFY_SLACK_WEBHOOK_URL")
_MIN_REDACT = 8
_LLM_KEY = next(pattern for kind, pattern, _ in _RULES if kind == "LLM_API_KEY")


def redact_configured_secrets(text: str, env: Mapping[str, str] | None = None) -> str:
    """Replace the configured value of every SECRET_ENV_NAMES variable, and anything shaped like an LLM API
    key, with a placeholder naming only the variable. Never returns or logs the value itself."""
    source = os.environ if env is None else env
    out = text
    for name in SECRET_ENV_NAMES:
        value = source.get(name) or ""
        if len(value) >= _MIN_REDACT and value in out:
            out = out.replace(value, f"<SECRET_REDACTED:{name}>")
    return _LLM_KEY.sub(_redacted("LLM_API_KEY"), out)
