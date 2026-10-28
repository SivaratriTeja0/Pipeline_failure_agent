"""SPEC Part M, sign-ins through the UI (API side): the client address for a sign-in is chosen in this order. A peer in
TRUSTED_UI_SERVERS may forward exactly one valid IP address; a peer in TRUSTED_PROXIES keeps the right-most untrusted
hop rule; anything else is the peer. Addresses are normalized; the per-client limit counts an IPv6 client as its /64;
the audit records the full address, which rule matched and why a forwarded value was rejected (never the value). The
forwarded address is used for nothing but the sign-in limit and the audit. No marker header changes anything."""

import ast
import json
import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from core.config import ConfigurationError, Settings
from core.trusted_proxies import limiter_key, normalize_address, parse_trusted_proxies, resolve_client
from tests.api_helpers import build_api

UI = "10.0.5.10"          # the agent's UI server
PROXY = "10.0.9.5"        # a reverse proxy in front of the API
OUTSIDER = "203.0.113.9"  # anyone else
LISTS = {"TRUSTED_UI_SERVERS": "10.0.5.10", "TRUSTED_PROXIES": "10.0.9.0/24"}
REPO = Path(__file__).resolve().parents[2]


def client_from(api, peer: str) -> TestClient:
    return TestClient(api.client.app, client=(peer, 50000))


def sign_in(client: TestClient, principal_id: str, headers: dict[str, str] | None = None) -> int:
    return client.post("/auth/login", headers=headers or {},
                       json={"principal_id": principal_id, "password": "wrong-test-only-pw"}).status_code


def login_audit(api, principal_id: str) -> list[dict]:
    return [e.payload for e in api.container.audit_store.for_incident(f"auth:{principal_id}")
            if e.payload.get("action") == "login"]


def one_failure(env: dict[str, str], peer: str, headers: dict[str, str] | None = None) -> dict:
    """One failed sign-in for the known principal carol, and its audit payload."""
    api = build_api(env=env)
    assert sign_in(client_from(api, peer), "carol", headers) == 401
    [payload] = login_audit(api, "carol")
    return payload


def budget(env: dict[str, str], peer: str, forwarded: list[str | None]) -> list[int]:
    """Failed sign-ins with unknown ids (no account lock), one per forwarded value: a 429 can only be the per-client
    limit (10 per minute)."""
    api = build_api(env=env)
    client = client_from(api, peer)
    return [sign_in(client, f"nobody-{i}", {} if f is None else {"X-Forwarded-For": f})
            for i, f in enumerate(forwarded)]


# ---------------------------------------------------------------- the six


def test_sending_x_triage_via_or_any_custom_header_changes_nothing():
    plain = one_failure(LISTS, UI, {"X-Forwarded-For": "198.51.100.7"})
    marked = one_failure(LISTS, UI, {"X-Forwarded-For": "198.51.100.7", "X-Triage-Via": "ui", "X-Real-IP": "1.1.1.1",
                                     "Forwarded": "for=1.1.1.1"})
    assert {k: plain[k] for k in ("client", "via")} == {k: marked[k] for k in ("client", "via")} == {
        "client": "198.51.100.7", "via": "ui_server"}
    outsider = one_failure(LISTS, OUTSIDER, {"X-Triage-Via": "ui", "X-Real-IP": "1.1.1.1"})
    assert outsider["client"] == OUTSIDER and outsider["via"] == "direct"
    assert "X-Triage-Via" not in (REPO / "frontend" / "streamlit_app.py").read_text(encoding="utf-8")


def test_spoofed_forwarded_for_from_an_untrusted_caller_ignored():
    payload = one_failure(LISTS, OUTSIDER, {"X-Forwarded-For": "198.51.100.7"})
    assert payload["client"] == OUTSIDER and payload["via"] == "direct" and "forwarded_rejected" not in payload
    codes = budget(LISTS, OUTSIDER, [f"198.51.100.{i}" for i in range(11)])
    assert codes[:10] == [401] * 10 and codes[10] == 429  # one budget, whatever it claims


@pytest.mark.parametrize("forwarded, reason", [
    ("198.51.100.7, 198.51.100.8", "more than one address"),
    ("not-an-ip", "not a valid IP address"),
    ("198.51.100.7:443", "not a valid IP address"),
    ("fe80::1%eth0", "not a valid IP address"),
    ("", "no address"),
    (None, "no address"),
    ("10.0.9.7", "a listed address"),  # itself a listed proxy
])
def test_invalid_or_multiple_forwarded_addresses_from_a_ui_server_fall_back_to_the_peer_and_are_audited(
        forwarded, reason):
    payload = one_failure(LISTS, UI, None if forwarded is None else {"X-Forwarded-For": forwarded})
    assert payload["client"] == UI and payload["via"] == "ui_server"
    assert payload["forwarded_rejected"] == reason
    if forwarded:
        assert forwarded not in json.dumps(payload)  # never the rejected value


def test_behaviour_is_unchanged_with_both_lists_empty():
    for peer in (UI, PROXY, OUTSIDER):
        payload = one_failure({}, peer, {"X-Forwarded-For": "198.51.100.7"})
        assert payload["client"] == peer and payload["via"] == "direct" and "forwarded_rejected" not in payload
    codes = budget({}, UI, [f"198.51.100.{i}" for i in range(11)])
    assert codes[:10] == [401] * 10 and codes[10] == 429


@pytest.mark.parametrize("ui, proxies", [
    ("10.0.5.10", "10.0.5.10"),                  # the same address
    ("10.0.5.10/32", "10.0.5.0/24"),             # a /32 inside a /24 of the other list
    ("10.0.5.0/24", "10.0.5.10"),                # and the other way round
    ("2001:db8::1", "2001:db8::/64"),
    ("::ffff:10.0.5.10", "10.0.5.0/24"),         # an IPv4-mapped entry is its IPv4 address
])
def test_an_address_in_both_lists_is_refused_at_startup(ui, proxies):
    with pytest.raises(ConfigurationError, match="TRUSTED_UI_SERVERS.*TRUSTED_PROXIES|overlap"):
        Settings.from_env({"TRUSTED_UI_SERVERS": ui, "TRUSTED_PROXIES": proxies})


@pytest.mark.parametrize("raw", ["*", "10.0.5.*", "0.0.0.0/0", "::/0", "::ffff:0:0/96", "10.0.5.10/24", "ui-host",
                                 "10.0.5.300"])
def test_trusted_ui_servers_refuses_what_trusted_proxies_refuses(raw):
    with pytest.raises(ConfigurationError, match="TRUSTED_UI_SERVERS"):
        Settings.from_env({"TRUSTED_UI_SERVERS": raw})


def test_addresses_are_normalized_before_counting():
    assert normalize_address("2001:DB8:0:0:0:0:0:1") == normalize_address("2001:db8::1") == "2001:db8::1"
    assert normalize_address("::ffff:198.51.100.7") == "198.51.100.7"
    assert normalize_address(" 198.51.100.7 ") == "198.51.100.7"
    for bad in ("fe80::1%eth0", "198.51.100.7:443", "", "x", "[2001:db8::1]"):
        assert normalize_address(bad) is None, bad
    assert limiter_key("2001:db8::1") == limiter_key("2001:db8::ffff") == "2001:db8::/64"  # deliberately coarse
    assert limiter_key("2001:db8:0:1::1") != limiter_key("2001:db8::1")
    assert limiter_key("198.51.100.7") == "198.51.100.7"
    # through the API: textual variants and the mapped form are one client, recorded in full
    assert one_failure(LISTS, UI, {"X-Forwarded-For": "2001:DB8::0:1"})["client"] == "2001:db8::1"
    assert one_failure(LISTS, UI, {"X-Forwarded-For": "::ffff:198.51.100.7"})["client"] == "198.51.100.7"
    # one /64 shares one budget; the audit keeps each full address
    codes = budget(LISTS, UI, [f"2001:db8::{i + 1:x}" for i in range(11)])
    assert codes[:10] == [401] * 10 and codes[10] == 429
    api = build_api(env=LISTS)
    for host in ("2001:db8::a", "2001:db8::b"):
        sign_in(client_from(api, UI), "carol", {"X-Forwarded-For": host})
    assert [p["client"] for p in login_audit(api, "carol")] == ["2001:db8::a", "2001:db8::b"]


# ---------------------------------------------------------------- the rule in full


def test_ui_server_peer_uses_exactly_one_forwarded_ip_and_proxy_peer_keeps_the_chain_rule():
    ui, proxies = parse_trusted_proxies(LISTS["TRUSTED_UI_SERVERS"]), parse_trusted_proxies(LISTS["TRUSTED_PROXIES"])
    assert resolve_client(UI, "198.51.100.7", proxies, ui) == ("198.51.100.7", "ui_server", None)
    assert resolve_client(UI, "1.1.1.1, 198.51.100.7", proxies, ui) == (UI, "ui_server", "more than one address")
    # a proxy keeps the S3 chain rule: the right-most hop that is not a listed proxy
    assert resolve_client(PROXY, "1.1.1.1, 198.51.100.7", proxies, ui) == ("198.51.100.7", "proxy", None)
    assert resolve_client(PROXY, "198.51.100.7, 10.0.9.7", proxies, ui) == ("198.51.100.7", "proxy", None)
    assert resolve_client(OUTSIDER, "198.51.100.7", proxies, ui) == (OUTSIDER, "direct", None)


def test_audit_via_follows_the_list_that_matched():
    assert one_failure(LISTS, UI, {"X-Forwarded-For": "198.51.100.7"})["via"] == "ui_server"
    assert one_failure(LISTS, PROXY, {"X-Forwarded-For": "198.51.100.7"})["via"] == "proxy"
    assert one_failure(LISTS, OUTSIDER, {"X-Forwarded-For": "198.51.100.7"})["via"] == "direct"


def test_forwarded_address_is_used_only_for_the_sign_in_limit_and_audit():
    api = build_api(env=LISTS)
    api.container.login.set_password("carol", "carol-test-only-passphrase")
    ok = client_from(api, UI).post("/auth/login", headers={"X-Forwarded-For": "198.51.100.7"},
                                   json={"principal_id": "carol", "password": "carol-test-only-passphrase"})
    assert ok.status_code == 200 and ok.json()["principal"]["principal_id"] == "carol"
    me = api.client.get("/me", headers={"Authorization": f"Bearer {ok.json()['token']}",
                                        "X-Forwarded-For": "198.51.100.99"})
    assert me.json()["principal_id"] == "carol" and me.json()["roles"] == ["APPROVER"]
    # only the sign-in route resolves a client address
    routes = ast.parse((REPO / "api" / "routes.py").read_text(encoding="utf-8"))
    callers = set()

    def visit(node: ast.AST, function: str | None) -> None:  # the innermost function each call sits in
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.Call) and getattr(child.func, "id", None) in ("resolve_client", "client_address"):
                callers.add(function)
            visit(child, child.name if isinstance(child, ast.FunctionDef) else function)

    visit(routes, None)
    assert callers == {"login"}
    reads_header = re.compile(r"headers\.(get|getlist|get_all)\(\s*[\"']x-forwarded-for[\"']", re.I)
    readers = [p.relative_to(REPO).as_posix() for d in ("api", "actions", "core", "security", "agent", "adapters")
               for p in (REPO / d).rglob("*.py") if reads_header.search(p.read_text(encoding="utf-8"))]
    assert readers == ["api/routes.py"]


def test_ui_sign_ins_get_per_browser_budgets_and_audit_via_ui_server():
    codes = budget(LISTS, UI, ["198.51.100.7"] * 10 + ["198.51.100.8"])
    assert codes == [401] * 11  # the second browser has its own budget
    codes = budget(LISTS, UI, ["198.51.100.7"] * 11)
    assert codes[10] == 429  # one browser, one budget
    assert one_failure(LISTS, UI, {"X-Forwarded-For": "198.51.100.7"})["via"] == "ui_server"


def test_compose_lists_only_the_ui_containers_fixed_address():
    compose = (REPO / "docker-compose.yml").read_text(encoding="utf-8")
    fixed = re.search(r"ipv4_address:\s*([0-9.]+)", compose).group(1)
    listed = re.search(r"TRUSTED_UI_SERVERS:\s*(\S+)", compose).group(1)
    subnet = re.search(r"subnet:\s*([0-9./]+)", compose).group(1)
    assert listed == fixed  # one address, not the subnet
    import ipaddress

    assert ipaddress.ip_address(fixed) in ipaddress.ip_network(subnet)
    assert Settings.from_env({"TRUSTED_UI_SERVERS": listed}).trusted_ui_servers == (f"{fixed}/32",)
