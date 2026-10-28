"""Which browser address the UI forwards to the API for a sign-in (SPEC Part M, sign-ins through the UI).

The UI may not import the server's code, so this is its own copy of the right-most untrusted hop rule; a test checks
it gives the same answer as core/trusted_proxies.py on the same cases.

- Forward only when the connection came from a proxy listed in TRUSTED_PROXIES. A connection Streamlit reports without
  an address (loopback) counts as listed only when 127.0.0.1 or ::1 is listed.
- Read only the X-Forwarded-For that proxy appended, from the right, skipping listed addresses: the first address
  that is not listed is the browser. A malformed header, or every address listed, forwards nothing.
- Return exactly one normalized address, or None. Streamlit's own address field is used only for the loopback rule,
  never forwarded; the header received is never copied.
"""

import ipaddress

_MAPPED_IPV4 = ipaddress.ip_network("::ffff:0:0/96")
_LOOPBACK = (ipaddress.ip_address("127.0.0.1"), ipaddress.ip_address("::1"))


def _networks(raw: str) -> tuple | None:
    """The listed proxies, or None when the list is unusable (the server refuses such a list at startup)."""
    networks = []
    for entry in (raw or "").split(","):
        entry = entry.strip()
        if not entry:
            continue
        if "*" in entry:
            return None
        try:
            network = ipaddress.ip_network(entry, strict=True)
        except ValueError:
            return None
        if network.prefixlen == 0 or (network.version == 6 and network.supernet_of(_MAPPED_IPV4)):
            return None
        if network.version == 6 and network.subnet_of(_MAPPED_IPV4):
            network = ipaddress.ip_network((network.network_address.ipv4_mapped, network.prefixlen - 96))
        networks.append(network)
    return tuple(networks)


def _address(text: str):
    if "%" in text:
        return None
    try:
        address = ipaddress.ip_address(text.strip())
    except ValueError:
        return None
    if address.version == 6 and address.ipv4_mapped is not None:
        return address.ipv4_mapped
    return address


def _listed(address, networks) -> bool:
    return any(address.version == n.version and address in n for n in networks)


def browser_address(peer: str | None, forwarded_for: str | None, trusted_proxies: str) -> str | None:
    """``peer`` is Streamlit's address for this connection (None for loopback); ``forwarded_for`` every X-Forwarded-For
    header received, comma-joined; ``trusted_proxies`` the TRUSTED_PROXIES setting."""
    networks = _networks(trusted_proxies)
    if not networks or not forwarded_for:
        return None
    if peer is None:
        if not any(_listed(loopback, networks) for loopback in _LOOPBACK):
            return None
    else:
        peer_address = _address(peer)
        if peer_address is None or not _listed(peer_address, networks):
            return None
    hops = [_address(part) for part in forwarded_for.split(",")]
    if any(hop is None for hop in hops):
        return None
    for hop in reversed(hops):
        if not _listed(hop, networks):
            return str(hop)
    return None


NO_LIST = "none (X-Forwarded-For is ignored)"
UNLISTED_FORWARDING_WARNING = ("X-Forwarded-For received but TRUSTED_PROXIES and TRUSTED_UI_SERVERS are empty: if a "
                               "reverse proxy or the agent's UI is in front, list it")
_notices: set[str] = set()  # each notice once per UI process (Streamlit reruns the page script, not this module)


def reset_notices() -> None:
    """For tests: forget which notices this process has already given."""
    _notices.clear()


def startup_line(trusted_proxies: str, trusted_ui_servers: str) -> str | None:
    """The proxy entries in effect for this UI process, the first time only (SPEC Part M)."""
    if "startup" in _notices:
        return None
    _notices.add("startup")
    entries = [", ".join(str(n) for n in (_networks(raw) or ())) or NO_LIST
               for raw in (trusted_proxies, trusted_ui_servers)]
    return f"TRUSTED_PROXIES: {entries[0]}; TRUSTED_UI_SERVERS: {entries[1]}"


def unlisted_forwarding_warning(trusted_proxies: str, trusted_ui_servers: str, *,
                                forwarded_present: bool) -> str | None:
    """The warning when X-Forwarded-For arrives while both lists are empty, once per process; never the value."""
    if not forwarded_present or (trusted_proxies or "").strip() or (trusted_ui_servers or "").strip():
        return None
    if "unlisted" in _notices:
        return None
    _notices.add("unlisted")
    return UNLISTED_FORWARDING_WARNING
