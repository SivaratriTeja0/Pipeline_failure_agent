"""Code-aware secret scrubbing for the DAG-file excerpt (SPEC Part H). Deterministic and heuristic: it catches the
common shapes a secret takes in Python source, and cannot recognise every secret. It runs before the Part M scrubber
(security/secrets.py), the PII masker and the injection scan; the model sees code only when SEND_CODE_EXCERPT_TO_LLM
is on.

Shapes: string values assigned (or passed by keyword) to names that suggest a secret; dictionary entries and headers
whose key suggests one; implicitly concatenated literals assigned to such a name, across lines; environment-variable
fallbacks; secret query parameters (including in f-strings); connection strings in URL or key=value form; and long
high-entropy or base64-like literals. ``secret_fraction`` is the share of the text's non-space characters that were
redacted, so a caller can refuse an excerpt that is mostly secret.
"""

import math
import re
from collections import Counter

from pydantic import BaseModel, Field

MOSTLY_SECRET = 0.5  # an excerpt with more than this share of redacted characters is UNAVAILABLE

_NAME_HINT = r"(?:pass(?:word|wd)?|pwd|secret|token|api_?key|apikey|key|credential|cred|dsn|conn|auth|signature|private)"
_SECRET_NAME = re.compile(rf"(?i)^[A-Za-z_]*{_NAME_HINT}[A-Za-z0-9_]*$")
_NOT_SECRET_NAME = re.compile(r"(?i)(?:_id|_name|_type|_path|_file)$")
_STRING = r"(?:[rbuf]|rb|br|fr|rf)?(?P<q>\"\"\"|'''|\"|')(?P<body>.*?)(?P=q)"

# NAME = "value" / NAME: str = "value" / name="value" (keyword argument)
_ASSIGN = re.compile(rf"(?P<name>\b[A-Za-z_][A-Za-z0-9_]*)\s*(?::\s*[A-Za-z_][\w\[\], .|]*)?\s*=\s*{_STRING}")
# "key": "value" (dictionary entry or header)
_DICT_ENTRY = re.compile(rf"(?P<kq>[\"'])(?P<key>[^\"'\n]{{1,60}})(?P=kq)\s*:\s*{_STRING}")
# NAME = ( "part" "part" ... ) across lines
_PAREN_ASSIGN = re.compile(r"(?P<name>\b[A-Za-z_][A-Za-z0-9_]*)\s*=\s*\(")
_LITERAL = re.compile(_STRING, re.DOTALL)
# os.environ.get("X", "fallback") / os.getenv("X", "fallback") / environ.get(...)
_ENV_FALLBACK = re.compile(rf"(?:environ\.get|getenv)\(\s*{_STRING}\s*,\s*(?P<fq>[\"'])(?P<fallback>[^\"'\n]*)(?P=fq)")
_QUERY_SECRET = re.compile(r"(?i)([?&](?:access_?token|token|api_?key|apikey|key|password|secret|sig|signature)=)"
                           r"([^&\s\"'{}]+)")
_URL_CREDENTIALS = re.compile(r"(?i)\b([a-z][a-z0-9+.\-]*://[^\s:/@\"']+):([^\s@/\"']+)@")
_KV_PASSWORD = re.compile(r"(?i)\b(password|passwd|pwd|secret|token)\s*=\s*([^\s\"';,&)]+)")
_LONG_LITERAL = re.compile(r"(?P<q>[\"'])(?P<body>[^\s\"']{20,})(?P=q)")
_BASE64ISH = re.compile(r"^[A-Za-z0-9+/=_-]{32,}$")


def _redacted(kind: str) -> str:
    return f"<SECRET_REDACTED:{kind}>"


class CodeScrub(BaseModel):
    text: str
    findings: dict[str, int] = Field(default_factory=dict)
    secret_fraction: float = 0.0


def _entropy(text: str) -> float:
    counts = Counter(text)
    return -sum(n / len(text) * math.log2(n / len(text)) for n in counts.values())


def _high_entropy(body: str) -> bool:
    has_letters, has_digits = any(c.isalpha() for c in body), any(c.isdigit() for c in body)
    if _BASE64ISH.match(body) and has_letters and has_digits:
        return True
    return has_letters and has_digits and _entropy(body) >= 3.0


def _secret_name(name: str) -> bool:
    return bool(_SECRET_NAME.match(name)) and not _NOT_SECRET_NAME.search(name)


class _Redactor:
    def __init__(self, text: str) -> None:
        self.text = text
        self.findings: Counter[str] = Counter()
        self.redacted_chars = 0

    def apply(self, pattern: re.Pattern[str], kind: str, group: str | int, *, when=None) -> None:
        """Replace ``group`` of each match (right to left, so offsets stay valid) when ``when(match)`` holds."""
        out = self.text
        for m in reversed(list(pattern.finditer(self.text))):
            if when is not None and not when(m):
                continue
            start, end = m.span(group)
            if end <= start or out[start:end].startswith("<SECRET_REDACTED"):
                continue
            self.redacted_chars += end - start
            self.findings[kind] += 1
            out = out[:start] + _redacted(kind) + out[end:]
        self.text = out

    def paren_assignments(self) -> None:
        out, pos = self.text, 0
        while (m := _PAREN_ASSIGN.search(out, pos)) is not None:
            pos = m.end()
            if not _secret_name(m.group("name")):
                continue
            depth, i = 1, m.end()
            while i < len(out) and depth:
                depth += {"(": 1, ")": -1}.get(out[i], 0)
                i += 1
            inner = out[m.end():i - 1]
            replaced, n = inner, 0
            for lit in reversed(list(_LITERAL.finditer(inner))):
                body_start, body_end = lit.span("body")
                if body_end > body_start and not inner[body_start:body_end].startswith("<SECRET_REDACTED"):
                    self.redacted_chars += body_end - body_start
                    replaced = replaced[:body_start] + _redacted("CODE_ASSIGNMENT") + replaced[body_end:]
                    n += 1
            if n:
                self.findings["CODE_ASSIGNMENT"] += 1
                out = out[:m.end()] + replaced + out[i - 1:]
                pos = m.end() + len(replaced)
        self.text = out


def scrub_code(text: str) -> CodeScrub:
    r = _Redactor(text)
    r.paren_assignments()
    r.apply(_ASSIGN, "CODE_ASSIGNMENT", "body",
            when=lambda m: _secret_name(m.group("name")) and len(m.group("body")) >= 6)
    r.apply(_DICT_ENTRY, "CODE_MAPPING", "body",
            when=lambda m: re.search(rf"(?i){_NAME_HINT}", m.group("key")) is not None and len(m.group("body")) >= 6)
    r.apply(_ENV_FALLBACK, "CODE_ENV_FALLBACK", "fallback", when=lambda m: len(m.group("fallback")) >= 4)
    r.apply(_URL_CREDENTIALS, "CONNECTION_STRING", 2)
    r.apply(_QUERY_SECRET, "CODE_QUERY_SECRET", 2)
    r.apply(_KV_PASSWORD, "CODE_KEY_VALUE", 2)
    r.apply(_LONG_LITERAL, "CODE_HIGH_ENTROPY", "body", when=lambda m: _high_entropy(m.group("body")))
    visible = sum(1 for c in text if not c.isspace())
    return CodeScrub(text=r.text, findings=dict(r.findings),
                     secret_fraction=round(r.redacted_chars / visible, 4) if visible else 0.0)
