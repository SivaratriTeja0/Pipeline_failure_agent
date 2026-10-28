"""The README's "Who does what" states SPEC A8's five roles and who is accountable for a clear, and "Hosting it" says
how to expose the agent safely; the numbers it quotes are the code's own."""

import inspect
from pathlib import Path

from security.auth import PasswordLogin

REPO = Path(__file__).resolve().parents[2]


def _flat(text: str) -> str:
    return " ".join(text.split())


def section(title: str) -> str:
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    return _flat(readme.split(f"### {title}", 1)[1].split("\n## ", 1)[0].split("\n### ", 1)[0])


ACCOUNTABLE = "Each executed clear is the responsibility of the approver(s) whose approval it consumed"


def test_who_does_what_names_every_a8_role_and_the_accountability_rule():
    text = section("Who does what")
    spec = _flat((REPO / "SPEC.md").read_text(encoding="utf-8"))
    for role in ("Operator", "Customer's Airflow admin", "Customer engineer", "Customer admin", "Customer approvers"):
        assert f"**{role}**" in text, role
        assert role in spec, role
    for words in ("the operator approves nothing", "the ADMIN role does not allow approving", ACCOUNTABLE,
                  "Airflow's own log names the write account", "watches Airflow's own audit log"):
        assert words in text, words
    assert ACCOUNTABLE in spec


def test_hosting_it_binds_locally_uses_https_and_lists_only_the_proxy():
    text = section("Hosting it")
    for words in ("--host 127.0.0.1", "--server.address 127.0.0.1", "listen 443 ssl", "proxy_set_header Upgrade",
                  "TRUSTED_PROXIES=127.0.0.1", "List the proxy's own address, and nothing broader",
                  "`DEMO_MODE=false`, `AUTH_PROVIDER=token`", "bootstrap-admin", "`/docs` returns 404"):
        assert words in text, words
    for words in ("TRUSTED_UI_SERVERS", "used only for the per-client sign-in limit and the sign-in audit",
                  "deliberately coarse", "Rerun the proxy check on any Streamlit upgrade",
                  "could also forward an address"):
        assert words in text, words


def test_the_nginx_example_appends_forwarded_for_limits_bodies_and_time_and_never_caches_the_api():
    readme = (REPO / "README.md").read_text(encoding="utf-8")
    nginx = readme.split("### Hosting it", 1)[1].split("```nginx", 1)[1].split("```", 1)[0]
    ui, api = nginx.split("# API:", 1)
    for block in (ui, api):
        assert "proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;" in block  # appended, never replaced
        assert "$remote_addr" not in block and "real_ip" not in block
        for directive in ("client_max_body_size", "client_body_timeout", "proxy_connect_timeout",
                          "proxy_read_timeout", "proxy_no_cache 1;", "proxy_cache_bypass 1;"):
            assert directive in block, directive
        assert "proxy_cache " not in block and "proxy_cache_valid" not in block
    for directive in ("proxy_send_timeout", 'add_header Cache-Control "no-store" always;'):
        assert directive in api, directive


def test_the_lock_the_readme_quotes_is_the_codes_default():
    defaults = inspect.signature(PasswordLogin.__init__).parameters
    failures, minutes = defaults["max_failures"].default, defaults["lockout_minutes"].default
    assert f"{failures} wrong passwords, {minutes} minutes" in section("Hosting it")
