# SPDX-License-Identifier: Apache-2.0
"""Per-client response rate limiting for UDP.

UDP source addresses are trivially forged, which makes any DNS server a
potential reflector in an amplification attack. :class:`RateLimiter`
gives each client network (an IPv4 /24 or IPv6 /56, so one attacker
cannot dodge it by rotating addresses within a block) a token bucket of
``rate`` responses per second with bursts up to ``burst``.

The table of buckets is bounded: when it is full the least recently
seen network is forgotten, so spoofing many sources costs memory only
up to ``max_clients`` entries. TCP needs no limit, since a completed
handshake proves the source address.
"""

from __future__ import annotations

import ipaddress
import time
from collections import OrderedDict
from collections.abc import Callable

__all__ = ["RateLimiter"]

IPV4_PREFIX = 24
IPV6_PREFIX = 56


def client_network(host: str) -> str:
    """The network a client address is accounted to."""
    try:
        ip = ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return host
    prefix = IPV4_PREFIX if ip.version == 4 else IPV6_PREFIX
    return str(ipaddress.ip_network((ip, prefix), strict=False))


class RateLimiter:
    """Token buckets per client network (see the module docstring)."""

    def __init__(
        self,
        rate: float,
        burst: int | None = None,
        *,
        max_clients: int = 65536,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        self.rate = rate
        self.burst = float(burst if burst is not None else max(1, int(rate)))
        if self.burst < 1:
            raise ValueError("burst must be at least 1")
        self.max_clients = max_clients
        self._clock = clock
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()

    def __len__(self) -> int:
        return len(self._buckets)

    def allow(self, host: str) -> bool:
        """Take one token for ``host``'s network if one is available."""
        key = client_network(host)
        now = self._clock()
        tokens, last = self._buckets.pop(key, (self.burst, now))
        tokens = min(self.burst, tokens + (now - last) * self.rate)
        allowed = tokens >= 1
        if allowed:
            tokens -= 1
        self._buckets[key] = (tokens, now)
        if len(self._buckets) > self.max_clients:
            self._buckets.popitem(last=False)
        return allowed
