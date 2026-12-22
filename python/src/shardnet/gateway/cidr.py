# SPDX-License-Identifier: Apache-2.0
"""IP address parsing and CIDR sets for access lists and trusted proxies.

A :class:`CidrSet` answers "is this address in any of these networks"
in time proportional to the number of distinct prefix lengths, not the
number of networks: networks are stored as masked integers in one hash
set per prefix length, so a lookup masks the address once per length
and probes a set. Access lists are typically a handful of lengths
(/8, /16, /24, /32), however many entries they hold.

IPv4-mapped IPv6 addresses (``::ffff:192.0.2.1``), which dual-stack
sockets report for IPv4 peers, are folded to plain IPv4 so one IPv4
entry covers both forms.
"""

from __future__ import annotations

import ipaddress
from collections.abc import Iterable, Iterator

__all__ = ["CidrSet", "IPAddress", "parse_ip"]

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address


def _fold(addr: IPAddress) -> IPAddress:
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return addr.ipv4_mapped
    return addr


def parse_ip(text: str) -> IPAddress | None:
    """Parse an address as peers and forwarding headers spell it.

    Accepts a bare address, ``[v6]`` with or without ``:port``, and
    ``v4:port``; drops an IPv6 zone index. Returns None for anything
    else (host names, ``unknown``, obfuscated identifiers), since a
    forwarding header is peer-controlled text.
    """
    text = text.strip()
    if text.startswith("["):
        end = text.find("]")
        if end < 0 or (end + 1 < len(text) and text[end + 1] != ":"):
            return None
        text = text[1:end]
    elif text.count(":") == 1:
        text = text.partition(":")[0]
    text = text.partition("%")[0]
    try:
        return _fold(ipaddress.ip_address(text))
    except ValueError:
        return None


class CidrSet:
    """A set of IPv4 and IPv6 networks with fast membership tests."""

    __slots__ = ("_entries", "_v4", "_v6")

    def __init__(self, entries: Iterable[str] = ()) -> None:
        self._v4: dict[int, set[int]] = {}
        self._v6: dict[int, set[int]] = {}
        self._entries: list[str] = []
        for entry in entries:
            self.add(entry)

    def add(self, entry: str) -> None:
        """Add a network (``10.0.0.0/8``) or a single address.

        Raises ``ValueError`` for malformed entries and for networks with
        host bits set (``10.0.0.1/8``), which usually hide a typo.
        """
        try:
            net = ipaddress.ip_network(entry.strip(), strict=True)
        except ValueError as e:
            raise ValueError(f"invalid network {entry!r}: {e}") from None
        if isinstance(net, ipaddress.IPv6Network) and net.prefixlen >= 96:
            mapped = net.network_address.ipv4_mapped
            if mapped is not None:
                net = ipaddress.IPv4Network((mapped, net.prefixlen - 96))
        table = self._v4 if net.version == 4 else self._v6
        table.setdefault(net.prefixlen, set()).add(int(net.network_address))
        self._entries.append(str(net))

    def __contains__(self, item: object) -> bool:
        if isinstance(item, str):
            addr = parse_ip(item)
        elif isinstance(item, ipaddress.IPv4Address | ipaddress.IPv6Address):
            addr = _fold(item)
        else:
            return False
        if addr is None:
            return False
        if addr.version == 4:
            table, bits = self._v4, 32
        else:
            table, bits = self._v6, 128
        value = int(addr)
        for prefix, networks in table.items():
            mask = ((1 << prefix) - 1) << (bits - prefix)
            if value & mask in networks:
                return True
        return False

    def __len__(self) -> int:
        return len(self._entries)

    def __bool__(self) -> bool:
        return bool(self._entries)

    def __iter__(self) -> Iterator[str]:
        return iter(self._entries)

    def __repr__(self) -> str:
        return f"CidrSet({self._entries!r})"
