"""TRUSTED_PROXIES (SPEC Part M, B5): which client address login rate limits and the login audit use.

The TCP peer, unless the peer is a listed reverse proxy. Then X-Forwarded-For is read from the right, skipping listed
addresses, and the first address that is not listed (the right-most untrusted hop) is the client: everything to its
left was written by the client itself and is never believed. Every address listed, or a missing or malformed header,
gives the peer. With the list empty the header is ignored entirely.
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
        networks.append(network)
    return tuple(networks)


def _address(text: str) -> Address | None:
    try:
        address = ipaddress.ip_address(text.strip())
    except ValueError:
        return None
    if address.version == 6 and address.ipv4_mapped is not None:
        return address.ipv4_mapped
    return address


def _listed(address: Address, proxies: tuple[Network, ...]) -> bool:
    return any(address.version == network.version and address in network for network in proxies)


def client_address(peer: str | None, forwarded_for: str | None, proxies: tuple[Network, ...]) -> str:
    """The client address to count and audit. ``forwarded_for`` is every X-Forwarded-For header, comma-joined."""
    fallback = peer or "unknown"
    peer_address = _address(peer or "")
    if not proxies or peer_address is None or not _listed(peer_address, proxies) or not forwarded_for:
        return fallback
    hops = [_address(part) for part in forwarded_for.split(",")]
    if any(hop is None for hop in hops):
        return fallback  # a malformed header is never half-believed
    for hop in reversed(hops):
        if not _listed(hop, proxies):
            return str(hop)
    return fallback
