"""SPEC Part M, B5 (TRUSTED_PROXIES): the client address used for login rate limits and the login audit is the TCP
peer, unless the peer is a listed proxy; then it is the right-most X-Forwarded-For address that is not itself listed.
With the list empty the header is ignored. A malformed entry, * or any other wildcard, and any range covering all
addresses (0.0.0.0/0, ::/0 and equivalents) refuse startup."""

import pytest
from fastapi.testclient import TestClient

from core.config import ConfigurationError, Settings
from core.trusted_proxies import client_address, parse_trusted_proxies
from tests.api_helpers import build_api

PROXY = "10.0.0.5"
LISTED = parse_trusted_proxies("10.0.0.0/24, 192.168.1.10")


def test_xff_ignored_when_trusted_proxies_empty():
    assert client_address("203.0.113.9", "198.51.100.7", ()) == "203.0.113.9"
    assert client_address(PROXY, "198.51.100.7", parse_trusted_proxies("")) == PROXY


def test_spoofed_xff_from_unlisted_peer_ignored():
    assert client_address("203.0.113.9", "1.2.3.4, 10.0.0.5", LISTED) == "203.0.113.9"


def test_listed_proxy_uses_rightmost_untrusted_hop():
    assert client_address(PROXY, "198.51.100.7", LISTED) == "198.51.100.7"
    # two listed proxies in a row: skip both, the client is the address before them
    assert client_address(PROXY, "198.51.100.7, 192.168.1.10", LISTED) == "198.51.100.7"


def test_spoofed_left_entries_behind_listed_proxy_ignored():
    # the client sent "X-Forwarded-For: 1.1.1.1"; the proxy appended the real address: the right-most untrusted wins
    assert client_address(PROXY, "1.1.1.1, 198.51.100.7", LISTED) == "198.51.100.7"


@pytest.mark.parametrize("xff", [None, "", "10.0.0.7", "10.0.0.7, 192.168.1.10", "not-an-ip", "198.51.100.7, junk",
                                 "198.51.100.7:443", "198.51.100.7,,"])
def test_all_listed_or_malformed_xff_falls_back_to_peer(xff):
    assert client_address(PROXY, xff, LISTED) == PROXY


@pytest.mark.parametrize("raw", ["*", "10.0.0.*", "0.0.0.0/0", "::/0", "::ffff:0:0/96", "10.0.0.5, 0.0.0.0/0",
                                 "0::0/0"])
def test_trusted_proxies_refuses_star_and_catch_all_ranges(raw):
    with pytest.raises(ValueError):
        parse_trusted_proxies(raw)
    with pytest.raises(ConfigurationError, match="TRUSTED_PROXIES"):
        Settings.from_env({"TRUSTED_PROXIES": raw})


@pytest.mark.parametrize("raw", ["10.0.0.300", "proxy.example.com", "10.0.0.0/33", "10.0.0.5/24x", "10.0.0.5 10.0.0.6"])
def test_trusted_proxies_refuses_malformed_entry(raw):
    with pytest.raises(ConfigurationError, match="TRUSTED_PROXIES"):
        Settings.from_env({"TRUSTED_PROXIES": raw})


def test_a_valid_list_is_accepted_and_a_host_bit_range_is_refused():
    assert Settings.from_env({"TRUSTED_PROXIES": "10.0.0.0/24, 2001:db8::1"}).trusted_proxies == ("10.0.0.0/24",
                                                                                                 "2001:db8::1/128")
    with pytest.raises(ConfigurationError, match="TRUSTED_PROXIES"):
        Settings.from_env({"TRUSTED_PROXIES": "10.0.0.5/24"})  # host bits set: say 10.0.0.0/24 or 10.0.0.5


def wrong_sign_in(client, xff, principal_id):
    """One failed sign-in. Unknown ids never lock an account, so a 429 can only come from the per-client limit."""
    return client.post("/auth/login", headers={"X-Forwarded-For": xff},
                       json={"principal_id": principal_id, "password": "wrong-test-only-pw"}).status_code


def test_the_login_limit_and_audit_use_the_resolved_address():
    api = build_api(env={"TRUSTED_PROXIES": ""})  # empty: a spoofed header cannot dodge the per-client limit
    codes = [wrong_sign_in(api.client, f"198.51.100.{i}", f"nobody-{i}") for i in range(11)]
    assert codes[:10] == [401] * 10 and codes[10] == 429
    api = build_api(env={"TRUSTED_PROXIES": ""})
    assert wrong_sign_in(api.client, "198.51.100.7", "alice") == 401
    [failure] = [e for e in api.container.audit_store.for_incident("auth:alice") if e.payload.get("action") == "login"]
    assert failure.payload["client"] == "testclient"  # the TCP peer, not the header


def test_behind_a_listed_proxy_the_limit_and_audit_follow_the_real_client():
    api = build_api(env={"TRUSTED_PROXIES": "10.0.0.0/24"})
    via_proxy = TestClient(api.client.app, client=(PROXY, 50000))
    codes = [wrong_sign_in(via_proxy, "1.1.1.1, 198.51.100.7", f"nobody-{i}") for i in range(11)]
    assert codes[:10] == [401] * 10 and codes[10] == 429  # one real client, one budget, whatever is on the left
    assert wrong_sign_in(via_proxy, "198.51.100.8", "carol") == 401  # another client behind the proxy: its own budget
    [failure] = [e for e in api.container.audit_store.for_incident("auth:carol") if e.payload.get("action") == "login"]
    assert failure.payload["client"] == "198.51.100.8"
