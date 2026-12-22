"""SPEC Part M: only the agent's TRUSTED_PROXIES rule reads X-Forwarded-For. uvicorn's own proxy-header handling is on
by default and trusts 127.0.0.1 (docs/ui_signin_proxy_check.md), so every documented start command turns it off:
the API with --no-proxy-headers, the UI with FORWARDED_ALLOW_IPS set to empty. Checked against a real uvicorn
process started with the Dockerfile's own command."""

import json
import re
import subprocess
import sys

import httpx

from tests.integration.test_servers_start import REPO, demo_env, free_port, wait_for


def dockerfile_api_command() -> list[str]:
    cmd = next(line for line in (REPO / "Dockerfile").read_text(encoding="utf-8").splitlines()
               if line.startswith("CMD "))
    return json.loads(cmd[len("CMD "):])


def test_every_documented_start_command_turns_uvicorn_proxy_headers_off():
    assert "--no-proxy-headers" in dockerfile_api_command()
    texts = {p: (REPO / p).read_text(encoding="utf-8")
             for p in ("README.md", "api/main.py", "frontend/api_client.py")}
    for path, text in texts.items():
        for line in text.splitlines():
            if re.search(r"uvicorn api\.main:app", line):
                assert "--no-proxy-headers" in line, (path, line)
    readme = texts["README.md"]
    for line in readme.splitlines():
        if re.search(r"streamlit run frontend/streamlit_app\.py", line) and "UI theme" not in line:
            assert "FORWARDED_ALLOW_IPS=" in line, line
    compose = (REPO / "docker-compose.yml").read_text(encoding="utf-8")
    assert re.search(r'^\s+FORWARDED_ALLOW_IPS: ""\s*(#.*)?$', compose, re.M)
    render = (REPO / "render.yaml").read_text(encoding="utf-8")  # Render Blueprint (docs/deploy_render.md)
    commands = [line for line in render.splitlines() if "dockerCommand:" in line]
    assert any("uvicorn api.main:app" in c for c in commands) and any("streamlit run" in c for c in commands)
    for line in commands:
        if "uvicorn api.main:app" in line:
            assert "--no-proxy-headers" in line, line
        if "streamlit run" in line:
            assert "FORWARDED_ALLOW_IPS= " in line, line
    for kit in ("demo/live_test/run_hero_live.py", "demo/live_test/run_etl_live.py"):
        assert '"FORWARDED_ALLOW_IPS="' in (REPO / kit).read_text(encoding="utf-8"), kit


def _forged_sign_ins(tmp_path, args: list[str]) -> list[int]:
    """11 failed sign-ins from 127.0.0.1, each with a different forged X-Forwarded-For; TRUSTED_PROXIES empty."""
    port = free_port()
    log = open(tmp_path / f"api-{port}.log", "wb")
    env = {**demo_env(tmp_path, AUTH_PROVIDER="token", TRUSTED_PROXIES=""), "ANTHROPIC_API_KEY": "",
           "OPENAI_API_KEY": ""}  # A-05: a subprocess never inherits a developer's real LLM keys
    proc = subprocess.Popen([sys.executable, "-m", *args, "--host", "127.0.0.1", "--port", str(port)], cwd=REPO,
                            env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        url = f"http://127.0.0.1:{port}"
        wait_for(f"{url}/health")
        return [httpx.post(f"{url}/auth/login", headers={"X-Forwarded-For": f"198.51.100.{i}"}, timeout=30,
                           json={"principal_id": f"nobody-{i}", "password": "wrong-test-only-pw"}).status_code
                for i in range(11)]
    finally:
        proc.terminate()
        proc.wait(timeout=20)
        log.close()


def test_with_the_dockerfile_command_a_local_forged_header_cannot_dodge_the_sign_in_limit(tmp_path):
    cmd = dockerfile_api_command()  # ["uvicorn", "api.main:app", "--host", ..., "--port", ..., flags]
    args = [a for i, a in enumerate(cmd) if a not in ("--host", "--port") and cmd[i - 1] not in ("--host", "--port")]
    codes = _forged_sign_ins(tmp_path, args)
    assert codes[:10] == [401] * 10 and codes[10] == 429


def test_control_uvicorns_default_would_let_it_through(tmp_path):
    """Shows the test above can fail: without the flag uvicorn hands the API the forged address."""
    codes = _forged_sign_ins(tmp_path, ["uvicorn", "api.main:app"])
    assert 429 not in codes
