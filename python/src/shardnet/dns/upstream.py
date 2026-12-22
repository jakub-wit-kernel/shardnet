# SPDX-License-Identifier: Apache-2.0
"""Upstream server selection by smoothed round-trip time.

Each upstream keeps a smoothed RTT (an exponentially weighted moving
average, as TCP does). A timeout or error counts as a slow sample, so a
dead server sinks to the back of the order. Every time the pool is
ordered, the servers that were not first have their estimate decayed a
little, as BIND does: a server that failed once is retried after a
while instead of being shunned forever, and a recovered one wins its
place back on its own merit.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from .transport import Server

__all__ = ["Upstream", "UpstreamPool"]

INITIAL_RTT = 0.05
ALPHA = 0.3
DECAY = 0.98
MAX_RTT = 30.0


@dataclass
class Upstream:
    """One upstream server and what we have learned about it."""

    server: Server
    srtt: float = INITIAL_RTT
    successes: int = 0
    failures: int = 0

    def record_success(self, rtt: float) -> None:
        self.successes += 1
        self.srtt += ALPHA * (rtt - self.srtt)

    def record_failure(self, waited: float) -> None:
        """A failure after ``waited`` seconds: at least double the estimate."""
        self.failures += 1
        self.srtt = min(MAX_RTT, max(2 * self.srtt, waited))


class UpstreamPool:
    """The upstreams of a forwarder, ordered fastest first."""

    def __init__(self, servers: Sequence[Server]) -> None:
        if not servers:
            raise ValueError("at least one upstream is required")
        self.upstreams = [Upstream(server) for server in servers]

    def order(self) -> list[Upstream]:
        """Upstreams by smoothed RTT; ties keep the configured order."""
        ranked = sorted(self.upstreams, key=lambda u: u.srtt)
        for other in ranked[1:]:
            other.srtt *= DECAY
        return ranked
