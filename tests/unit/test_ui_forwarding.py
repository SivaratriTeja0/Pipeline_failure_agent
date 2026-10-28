"""SPEC Part M, sign-ins through the UI (UI side): the UI forwards one normalized browser address, read from the
X-Forwarded-For its proxy appended by the right-most untrusted hop rule, and only when the connection came from a
listed proxy (a connection Streamlit reports without an address counts only when loopback is listed). It never
copies the header it received, never uses Streamlit's own address field otherwise, and sends no marker header. The
UI may not import the server's code, so its copy of the rule is checked against the server's on the same cases."""

import ast
import sys
from pathlib import Path

import httpx
import pytest

from core.trusted_proxies import client_address, normalize_address, parse_trusted_proxies

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "frontend"))
from api_client import TriageApi  # noqa: E402
from forwarding import browser_address  # noqa: E402

PROXIES = "10.0.9.0/24"


def test_ui_forwards_nothing_when_not_behind_a_listed_proxy():
    assert browser_address("203.0.113.9", "198.51.100.7", PROXIES) is None  # peer not listed
    assert browser_address("10.0.9.5", "198.51.100.7", "") is None          # nothing listed
    assert browser_address(None, "198.51.100.7", PROXIES) is None           # loopback, not listed
    assert browser_address("10.0.9.5", None, PROXIES) is None               # nothing appended
    assert browser_address("10.0.9.5", "198.51.100.7", "*") is None         # an unusable list forwards nothing


def test_ui_forwards_one_normalized_rightmost_untrusted_browser_address():
    assert browser_address("10.0.9.5", "198.51.100.7", PROXIES) == "198.51.100.7"
    assert browser_address("10.0.9.5", "1.1.1.1, 198.51.100.7", PROXIES) == "198.51.100.7"  # forged left entry
    assert browser_address("10.0.9.5", "198.51.100.7, 10.0.9.6", PROXIES) == "198.51.100.7"  # two proxies
    assert browser_address("10.0.9.5", "2001:DB8::0:1", PROXIES) == "2001:db8::1"
    assert browser_address("10.0.9.5", "::ffff:198.51.100.7", PROXIES) == "198.51.100.7"
    for bad in ("junk", "198.51.100.7, junk", "fe80::1%eth0", "198.51.100.7:443", "10.0.9.6"):
        assert browser_address("10.0.9.5", bad, PROXIES) is None, bad


def test_ui_localhost_peer_counts_as_proxy_only_when_loopback_listed():
    assert browser_address(None, "198.51.100.7", "127.0.0.1") == "198.51.100.7"
    assert browser_address(None, "198.51.100.7", "::1") == "198.51.100.7"
    assert browser_address(None, "198.51.100.7", "10.0.9.0/24") is None


def test_ui_never_copies_an_incoming_x_forwarded_for():
    sent: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(200, json={"token": "t", "expires_at": "x", "principal": {}})

    api = TriageApi("http://api.test", http=httpx.Client(base_url="http://api.test",
                                                         transport=httpx.MockTransport(handler)))
    api.login("alice", "pw", forwarded_for=None)
    api.login("alice", "pw", forwarded_for="198.51.100.7")
    assert "x-forwarded-for" not in sent[0].headers
    assert sent[1].headers.get_list("x-forwarded-for") == ["198.51.100.7"]
    assert not [k for r in sent for k in r.headers if k.lower().startswith("x-triage")]
    # the app reads the incoming header only to hand it to browser_address, and never Streamlit's address otherwise
    app = (REPO / "frontend" / "streamlit_app.py").read_text(encoding="utf-8")
    tree = ast.parse(app)
    uses = [n for n in ast.walk(tree) if isinstance(n, ast.Attribute) and n.attr == "ip_address"]
    assert len(uses) == 1
    assert app.count('"X-Forwarded-For"') == 1


@pytest.mark.parametrize("peer, forwarded", [
    ("10.0.9.5", "198.51.100.7"), ("10.0.9.5", "1.1.1.1, 198.51.100.7"), ("10.0.9.5", "198.51.100.7, 10.0.9.6"),
    ("10.0.9.5", "junk"), ("10.0.9.5", "10.0.9.6, 10.0.9.7"), ("203.0.113.9", "198.51.100.7"),
    ("10.0.9.5", "::ffff:198.51.100.7"), ("10.0.9.5", "2001:DB8::1"), ("10.0.9.5", "fe80::1%eth0"),
])
def test_the_uis_copy_of_the_rule_matches_the_servers(peer, forwarded):
    server = client_address(peer, forwarded, parse_trusted_proxies(PROXIES))
    expected = None if server == peer else normalize_address(server)
    assert browser_address(peer, forwarded, PROXIES) == expected
