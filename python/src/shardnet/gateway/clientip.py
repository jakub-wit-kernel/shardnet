# SPDX-License-Identifier: Apache-2.0
"""Deriving the client address behind trusted proxies.

``X-Forwarded-For`` is a list each proxy appends its peer's address to,
so only the entries added by proxies we trust are believable. Starting
from the TCP peer, :func:`client_address` walks the list from the right
for as long as the hop it is looking at is a trusted proxy; the first
untrusted address is the client. A peer that is not a trusted proxy is
the client itself, whatever the header claims, so a client cannot
choose its rate-limit key or slip past an access list by sending a
forged header.

An entry that does not parse ends the walk: the trusted hop that
forwarded the garbage is the last address we can vouch for.
"""

from __future__ import annotations

from collections.abc import Sequence

from .cidr import CidrSet, parse_ip

__all__ = ["MAX_FORWARDED_HOPS", "client_address", "forwarded_chain"]

MAX_FORWARDED_HOPS = 32
"""X-Forwarded-For entries examined; a longer chain is cut from the left."""


def forwarded_chain(values: Sequence[str]) -> list[str]:
    """The X-Forwarded-For entries of every field, in order, stripped.

    Only the last :data:`MAX_FORWARDED_HOPS` entries are kept: the walk
    starts from the right, and a peer-controlled header must not cost
    unbounded work.
    """
    entries = [part.strip() for value in values for part in value.split(",")]
    return [e for e in entries if e][-MAX_FORWARDED_HOPS:]


def client_address(
    peer: str | None, forwarded_for: Sequence[str], trusted: CidrSet
) -> str:
    """The client's IP address as text, or ``peer`` if nothing better is known.

    ``forwarded_for`` holds the raw X-Forwarded-For field values.
    """
    if peer is None:
        return "unknown"
    current = parse_ip(peer)
    if current is None:
        return peer
    if not trusted:
        return str(current)
    for entry in reversed(forwarded_chain(forwarded_for)):
        if current not in trusted:
            break
        hop = parse_ip(entry)
        if hop is None:
            break
        current = hop
    return str(current)
