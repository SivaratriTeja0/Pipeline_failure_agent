"""I24 (SPEC Part H): code-aware secret scrubbing of the DAG-file excerpt. Heuristic by design: these are the shapes
it must catch. A planted secret must never survive into the excerpt; an excerpt that is mostly secret is UNAVAILABLE.
"""

import pytest

from agent.evidence_pipeline import EvidencePipeline
from core.evidence.dag_code import DagCodeStatus, build_excerpt, locate
from security.code_secrets import MOSTLY_SECRET, scrub_code

DAG = "/opt/airflow/dags/sales_etl.py"
TRACE = ('Traceback (most recent call last):\n  File "/opt/airflow/dags/sales_etl.py", line 8, in load\n'
         "    cursor.execute(MERGE_SQL)\nOperationalError: boom\n")

# (shape, code line(s), the secret value that must not survive). Every value says PLANTED: obviously fake, never the
# shape of a real provider key (asserted below), while keeping the shape each scrubbing rule must catch.
PLANTED = [
    ("password assignment",
     'DB_PASSWORD = "PLANTED-Sup3rS3cretPassw0rd!"', "PLANTED-Sup3rS3cretPassw0rd!"),  # check-no-secrets: allow (planted test secret)
    ("connection string", 'URI = "postgresql://etl:PLANTEDHunter2Pass@db.internal:5432/sales"', "PLANTEDHunter2Pass"),
    ("high-entropy key", 'SIGNING = "PLANTEDq8Zr2LkP0vXy7TbN4mWc9HsJ1d"', "PLANTEDq8Zr2LkP0vXy7TbN4mWc9HsJ1d"),
    ("f-string token", 'url = f"https://api.example.com/v1?token=PLANTEDab12CD34ef56GH78&user={user}"',
     "PLANTEDab12CD34ef56GH78"),
    ("dictionary entry",
     'conf = {"password": "PLANTED-pa55w0rd", "host": "db"}', "PLANTED-pa55w0rd"),  # check-no-secrets: allow (planted test secret)
    ("header", 'headers = {"Authorization": "Token PLANTED9f8e7d6c5b4a39281706f5e4d3c2b1a0"}',
     "PLANTED9f8e7d6c5b4a39281706f5e4d3c2b1a0"),
    ("api key header",
     'headers = {"X-API-Key": "PLANTED_k3y_77aa88bb99cc"}', "PLANTED_k3y_77aa88bb99cc"),  # check-no-secrets: allow (planted test secret)
    ("environment fallback", 'pw = os.environ.get("DB_PASS", "PLANTED-fallbackS3cret")', "PLANTED-fallbackS3cret"),
    ("getenv fallback", 'tok = os.getenv("API_TOKEN", "PLANTED_tok_1234567890abcdef")', "PLANTED_tok_1234567890abcdef"),
    ("base64 blob", 'CERT = "PLANTEDQkFTRTY0LWJsb2ItZm9yLXRlc3RzLW9ubHk0MjQyNDI0"',
     "PLANTEDQkFTRTY0LWJsb2ItZm9yLXRlc3RzLW9ubHk0MjQyNDI0"),
    ("key=value dsn", 'DSN = "host=db.internal user=etl password=PLANTEDdsnPa55 dbname=sales"', "PLANTEDdsnPa55"),
]
SPLIT = ('SECRET_KEY = ("PLANTEDabcd1234"\n              "PLANTEDefgh5678")', ("PLANTEDabcd1234", "PLANTEDefgh5678"))
MOSTLY_SECRET_LITERAL = "PLANTEDZq8r2LkP0vXy7TbN4mWc9HsJ1dFa6GeU"


@pytest.mark.parametrize("shape, code, secret", PLANTED, ids=[p[0] for p in PLANTED])
def test_I24_a_planted_secret_is_scrubbed(shape, code, secret):
    out = scrub_code(code + "\n")
    assert secret not in out.text, shape
    assert out.findings


def test_I24_a_secret_split_over_two_lines_is_scrubbed():
    code, parts = SPLIT
    out = scrub_code(code + "\n")
    assert not any(part in out.text for part in parts)


def test_I24_ordinary_code_is_left_alone():
    code = 'MERGE_SQL = "MERGE INTO analytics.sales USING staging.sales ON id"\ncursor.execute(MERGE_SQL)\n'
    out = scrub_code(code)
    assert out.text == code and not out.findings and out.secret_fraction == 0


def _file(*block: str, at: int = 8) -> bytes:
    lines = [f'result_{i} = transform(frame_{i}, column="amount", how="left")' for i in range(1, 20)]
    lines[at - 1] = "cursor.execute(MERGE_SQL)"
    for i, line in enumerate(block):
        lines[at - 4 + i] = line
    return ("\n".join(lines) + "\n").encode("utf-8")


def test_I24_planted_secrets_never_reach_the_excerpt():
    block = [c for _, c, _ in PLANTED[:3]]
    code = build_excerpt(locate(TRACE, DAG), _file(*block), airflow_major=2)
    assert code.info.status is DagCodeStatus.EXCERPT
    assert not any(secret in code.text for _, _, secret in PLANTED[:3])


def test_I24_an_excerpt_that_is_mostly_secret_is_unavailable():
    lines = [f'K{i} = "{MOSTLY_SECRET_LITERAL[i:] + "Ab" * 8}"' for i in range(19)]
    lines[7] = "cursor.execute(MERGE_SQL)"
    code = build_excerpt(locate(TRACE, DAG), ("\n".join(lines) + "\n").encode(), airflow_major=2)
    assert code.info.status is DagCodeStatus.UNAVAILABLE and code.text is None
    assert code.info.reason == "the excerpt is mostly secret"
    assert MOSTLY_SECRET == 0.5


def test_I24_pii_in_a_comment_is_masked_before_anyone_sees_it():
    block = ["# owner: jane.doe@example.com, call +1 415 555 0134 if this fails"]
    code = build_excerpt(locate(TRACE, DAG), _file(*block), airflow_major=2)
    masked = EvidencePipeline().clean_text(code.text)
    assert "jane.doe@example.com" not in masked and "<EMAIL_1>" in masked


VALUES = [secret for _, _, secret in PLANTED] + list(SPLIT[1]) + [MOSTLY_SECRET_LITERAL]


def test_I24_planted_values_are_marked_and_match_no_provider_key_format():
    """Every planted value says PLANTED, and none has the shape of a real provider key (scripts/check_no_secrets.py)."""
    import importlib.util
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "scripts" / "check_no_secrets.py"
    spec = importlib.util.spec_from_file_location("check_no_secrets", path)
    scanner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(scanner)
    provider = [(kind, p) for kind, p, _ in scanner.PATTERNS if kind not in ("secret assignment",
                                                                            "secret in env assignment")]
    for value in VALUES:
        assert "PLANTED" in value, value
        assert not [kind for kind, p in provider if p.search(value)], value
