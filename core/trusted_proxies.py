"""TRUSTED_PROXIES and TRUSTED_UI_SERVERS (SPEC Part M, B5): which client address the sign-in limit and the sign-in
audit use. Nothing else in the server reads X-Forwarded-For, and the address chosen is used for nothing else.

In this order (resolve_client):
1. The TCP peer is one of the agent's own UI servers (TRUSTED_UI_SERVERS): X-Forwarded-For must be exactly one valid IP
   address, used unless it is itself listed; anything else is rejected and the peer is used, with the reason.
2. The peer is a listed reverse proxy (TRUSTED_PROXIES): X-Forwarded-For is read from the right, skipping listed
   addresses, and the first address that is not listed (the right-most untrusted hop) is the client; everything to
   its left was written by the client itself and is never believed. Every address listed, or a missing or malformed
   header, gives the peer.
3. Otherwise the peer; the header is ignored. With both lists empty it is always ignored.

Addresses are normalized (IPv4-mapped IPv6 is its IPv4 address, IPv6 is canonical, a zone ID is invalid). The
per-client limit counts an IPv6 client as its /64 (limiter_key); the audit keeps the full address.
"""

import ipaddress

Network = ipaddress.IPv4Network | ipaddress.IPv6Network
Address = ipaddress.IPv4Address | ipaddress.IPv6Address
_MAPPED_IPV4 = ipaddress.ip_network("::ffff:0:0/96")


def parse_trusted_proxies(raw: str | None) -> tuple[Network, ...]:
    """Comma-separated IP addresses or CIDR ranges. Raises ValueError on a malformed entry, a wildcard, a range with
    host bits set, or a range covering all addresses (0.0.0.0/0, ::/0, or every IPv4-mapped address)."""
    networks: list[Network] = []
    for entry in (raw or "").split(","):
        entry = entry.strip()
        if not entry:
            continue
        if "*" in entry:
            raise ValueError(f"{entry!r}: wildcards are not allowed; list each proxy address or range")
        try:
            network = ipaddress.ip_network(entry, strict=True)
        except ValueError as exc:
            raise ValueError(f"{entry!r} is not an IP address or CIDR range ({exc})") from None
        if network.prefixlen == 0 or (network.version == 6 and network.supernet_of(_MAPPED_IPV4)):
            raise ValueError(f"{entry!r} covers all addresses: anyone could then choose their own address")
        if network.version == 6 and network.subnet_of(_MAPPED_IPV4):  # an IPv4-mapped range is its IPv4 range
            network = ipaddress.ip_network((network.network_address.ipv4_mapped, network.prefixlen - 96))
        networks.append(network)
    return tuple(networks)


def overlapping(first: tuple[Network, ...], second: tuple[Network, ...]) -> list[tuple[str, str]]:
    """Entries of the two lists that share an address: the same, or one contained in the other."""
    return [(str(a), str(b)) for a in first for b in second if a.version == b.version and a.overlaps(b)]


def _address(text: str) -> Address | None:
    if "%" in text:  # a zone ID (fe80::1%eth0) names an interface on one machine: never a client address
        return None
    try:
        address = ipaddress.ip_address(text.strip())
    except ValueError:
        return None
    if address.version == 6 and address.ipv4_mapped is not None:
        return address.ipv4_mapped
    return address


def _listed(address: Address, proxies: tuple[Network, ...]) -> bool:
    return any(address.version == network.version and address in network for network in proxies)


def normalize_address(text: str | None) -> str | None:
    """The canonical form of one IP address, or None when it is not exactly one valid address."""
    address = _address(text or "")
    return None if address is None else str(address)


def limiter_key(address: str) -> str:
    """What the per-client limit counts: an IPv4 address as itself, an IPv6 address as its /64 (deliberately coarse:
    one network cannot spread attempts over its many addresses; everyone behind it shares one budget)."""
    parsed = _address(address)
    if parsed is None or parsed.version == 4:
        return address
    return str(ipaddress.ip_network((parsed, 64), strict=False))


def resolve_client(peer: str | None, forwarded_for: str | None, proxies: tuple[Network, ...],
                   ui_servers: tuple[Network, ...]) -> tuple[str, str, str | None]:
    """(client address, via, why a forwarded value was rejected or None). via is "ui_server", "proxy" or "direct":
    which rule matched. ``forwarded_for`` is every X-Forwarded-For header, comma-joined."""
    peer_address = _address(peer or "")
    fallback = str(peer_address) if peer_address is not None else (peer or "unknown")
    if peer_address is not None and _listed(peer_address, ui_servers):
        parts = [part for part in (forwarded_for or "").split(",")]
        if not (forwarded_for or "").strip():
            return fallback, "ui_server", "no address"
        if len(parts) != 1:
            return fallback, "ui_server", "more than one address"
        forwarded = _address(parts[0])
        if forwarded is None:
            return fallback, "ui_server", "not a valid IP address"
        if _listed(forwarded, ui_servers) or _listed(forwarded, proxies):
            return fallback, "ui_server", "a listed address"
        return str(forwarded), "ui_server", None
    if peer_address is not None and _listed(peer_address, proxies):
        return client_address(peer, forwarded_for, proxies), "proxy", None
    return fallback, "direct", None


def client_address(peer: str | None, forwarded_for: str | None, proxies: tuple[Network, ...]) -> str:
    """The client address to count and audit. ``forwarded_for`` is every X-Forwarded-For header, comma-joined."""
    peer_address = _address(peer or "")
    fallback = str(peer_address) if peer_address is not None else (peer or "unknown")
    if not proxies or peer_address is None or not _listed(peer_address, proxies) or not forwarded_for:
        return fallback
    hops = [_address(part) for part in forwarded_for.split(",")]
    if any(hop is None for hop in hops):
        return fallback  # a malformed header is never half-believed
    for hop in reversed(hops):
        if not _listed(hop, proxies):
            return str(hop)
    return fallback
