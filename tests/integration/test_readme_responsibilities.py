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
    assert "Known limit: sign-ins through the UI share one budget" in text  # stated, not hidden


def test_the_lock_the_readme_quotes_is_the_codes_default():
    defaults = inspect.signature(PasswordLogin.__init__).parameters
    failures, minutes = defaults["max_failures"].default, defaults["lockout_minutes"].default
    assert f"{failures} wrong passwords, {minutes} minutes" in section("Hosting it")
