# SPDX-License-Identifier: Apache-2.0
"""One upstream endpoint and everything the gateway knows about it.

An :class:`Endpoint` carries the state that several mechanisms share:
the active health checker sets :attr:`~Endpoint.healthy`, passive
outlier detection sets :attr:`~Endpoint.ejected_until`, the balancers
read :attr:`~Endpoint.inflight` and :meth:`~Endpoint.effective_weight`.
Keeping it in one object is what lets a config reload carry health over:
the new configuration adopts the same object for an unchanged address.

Time is always passed in (``now``, monotonic seconds) instead of read
from a clock, so every decision is reproducible in tests.

Slow start: an endpoint that comes back (health checks pass again, or
an ejection ends) starts at a fraction of its weight and ramps up
linearly over the slow-start window, so a cold cache or JIT is not hit
with a full share of traffic at once.
"""

from __future__ import annotations

from typing import Any

from shardnet.common.netutil import format_address

__all__ = ["MIN_SLOW_START_FACTOR", "Endpoint"]

MIN_SLOW_START_FACTOR = 0.1
"""Share of its weight a just-recovered endpoint starts with."""


class Endpoint:
    """An upstream address with its weight, load and health state."""

    def __init__(
        self, host: str, port: int, weight: int = 1, *, slow_start: float = 0.0
    ) -> None:
        if weight < 1:
            raise ValueError("endpoint weight must be at least 1")
        self.host = host
        self.port = port
        self.weight = weight
        self.slow_start = slow_start
        self.key = format_address(host, port)
        self.inflight = 0
        """Requests currently using this endpoint."""
        self.healthy = True
        """Verdict of the active health checks (True until they say otherwise)."""
        self.check_streak = 0
        """Consecutive health-check results agreeing with each other: positive
        for passes, negative for failures."""
        self.consecutive_5xx = 0
        self.consecutive_connect_failures = 0
        self.ejections = 0
        """Ejections so far; each one lasts twice as long as the last."""
        self.ejected_until = 0.0
        self.recovered_at: float | None = None
        self.requests = 0
        self.failures = 0

    def ejected(self, now: float) -> bool:
        return now < self.ejected_until

    def available(self, now: float) -> bool:
        """Whether new requests may be sent here."""
        return self.healthy and not self.ejected(now)

    def recover(self, at: float) -> None:
        """Start slow start at ``at`` (health came back or an ejection ends)."""
        self.recovered_at = at

    def slow_start_factor(self, now: float) -> float:
        """The share of its weight the endpoint gets right now, in (0, 1]."""
        if self.slow_start <= 0 or self.recovered_at is None:
            return 1.0
        elapsed = now - self.recovered_at
        if elapsed >= self.slow_start:
            self.recovered_at = None
            return 1.0
        return max(MIN_SLOW_START_FACTOR, elapsed / self.slow_start)

    def effective_weight(self, now: float) -> float:
        return self.weight * self.slow_start_factor(now)

    def load(self, now: float) -> float:
        """Requests in flight relative to weight, for least-load balancing."""
        return (self.inflight + 1) / self.effective_weight(now)

    def status(self, now: float) -> dict[str, Any]:
        """A JSON-ready snapshot for the admin API."""
        return {
            "address": self.key,
            "weight": self.weight,
            "healthy": self.healthy,
            "ejected": self.ejected(now),
            "ejected_for": round(max(0.0, self.ejected_until - now), 3),
            "ejections": self.ejections,
            "available": self.available(now),
            "inflight": self.inflight,
            "slow_start_factor": round(self.slow_start_factor(now), 3),
            "requests": self.requests,
            "failures": self.failures,
        }

    def __repr__(self) -> str:
        return f"<Endpoint {self.key} w={self.weight}>"
