"""A-06 / A-07 / A-24: the Docker files keep the stack local, MOCK by default and secret-free.

Text checks (no YAML parser in the requirements): every published port is bound to 127.0.0.1; the API never
loads .env (a local .env may hold real LLM keys); no LLM key or credential is set in a compose file; the FAKE
AIRFLOW service exists only under the demo profile and is the only SSRF-allowlisted host.
"""

import re
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
COMPOSE_FILES = [REPO / "docker-compose.yml", REPO / "demo" / "live_test" / "docker-compose.yml",
                 REPO / "demo" / "live_test" / "docker-compose.airflow3.yml"]
PORT_LINE = re.compile(r'^\s*-\s*"([^"]+)"', re.M)


def ports(text: str) -> list[str]:
    block = re.findall(r"ports:\n((?:\s+-.*\n)+)", text)
    return [p for b in block for p in PORT_LINE.findall(b)]


def test_every_published_port_is_bound_to_localhost():
    for path in COMPOSE_FILES:
        found = ports(path.read_text(encoding="utf-8"))
        assert found, path
        assert all(re.fullmatch(r"127\.0\.0\.1:\d+:\d+", p) for p in found), (path.name, found)


def test_the_stack_never_loads_dot_env_or_sets_llm_keys():
    text = (REPO / "docker-compose.yml").read_text(encoding="utf-8")
    assert not re.search(r"path:\s*\.env\s*$", text, re.M) and not re.search(r"env_file:\s*\.env\s*$", text, re.M)
    assert "path: .env.compose" in text  # the deliberate opt-in file
    for name in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY", "AIRFLOW_WRITE_", "SECRETS_ENCRYPTION_KEY", "WEBHOOK_SECRET"):
        assert name not in text, name
    assert "${" not in text  # no interpolation: compose's own .env reading can never inject a value


def test_fake_airflow_is_demo_only_and_the_only_allowlisted_host():
    text = (REPO / "docker-compose.yml").read_text(encoding="utf-8")
    service = text.split("  fake-airflow:\n", 1)[1].split("\n\n", 1)[0]
    assert 'profiles: ["demo"]' in service and "demo.fake_airflow.app:app" in service
    assert re.findall(r"AIRFLOW_ALLOWED_HOSTS:\s*(\S+)", text) == ["fake-airflow"]


def test_image_never_contains_dot_env():
    dockerfile = (REPO / "Dockerfile").read_text(encoding="utf-8")
    assert not re.search(r"^\s*(COPY|ADD)\s+.*\.env", dockerfile, re.M)
    ignored = (REPO / ".dockerignore").read_text(encoding="utf-8").split()
    assert ".env" in ignored and ".env.compose" in ignored


def test_image_ships_the_streamlit_config_but_never_its_secrets():
    """A-16: the container UI keeps the theme and toolbarMode=viewer; secrets.toml stays out of the image."""
    dockerfile = (REPO / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY .streamlit/config.toml ./.streamlit/config.toml" in dockerfile
    assert ".streamlit/secrets.toml" in (REPO / ".dockerignore").read_text(encoding="utf-8").split()


def test_non_root_user_can_write_evaluation_results():
    """The Evaluation page runs the evaluator as the non-root user; evaluation/results is not in the image, so the
    Dockerfile must create it owned by that user (otherwise PermissionError and 'No evaluation results yet')."""
    dockerfile = (REPO / "Dockerfile").read_text(encoding="utf-8")
    setup = dockerfile.split("USER triage", 1)[0]
    assert re.search(r"mkdir -p [^\n]*/app/evaluation/results", setup)
    assert re.search(r"chown triage [^\n]*/app/evaluation/results", setup)
    assert "evaluation/results" in (REPO / ".dockerignore").read_text(encoding="utf-8").split()


def test_line_endings_are_normalized_and_shell_scripts_stay_lf():
    """A-17: text files are LF in the repository; scripts run inside Linux containers are always LF."""
    rules = (REPO / ".gitattributes").read_text(encoding="utf-8").splitlines()
    assert "* text=auto" in rules and "*.sh text eol=lf" in rules
    for script in REPO.rglob("*.sh"):
        if ".venv" not in script.parts:
            assert b"\r\n" not in script.read_bytes(), script
