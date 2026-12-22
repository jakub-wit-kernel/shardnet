# SPDX-License-Identifier: Apache-2.0
"""Passive outlier detection: eject endpoints that keep failing real traffic.

Active health checks probe one URL every few seconds; real requests
find a broken endpoint much sooner. Every proxied request reports its
outcome here. ``consecutive_5xx`` server errors in a row, or
``consecutive_connect_failures`` failed connects in a row, eject the
endpoint: it gets no traffic until the ejection ends.

Ejections back off exponentially: the n-th ejection lasts
``base_ejection * 2**(n-1)``, capped at ``max_ejection``, so an
endpoint that fails every time it comes back spends most of its time
out. An endpoint that stays in service for ``max_ejection`` after its
last ejection has its count reset.

``max_ejected_percent`` bounds how much of an upstream may be ejected
at once, so a fault on the gateway's side (or an upstream-wide
outage) does not empty the pool; at least one endpoint can always be
ejected. When an ejection ends the endpoint goes through slow start.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

from .endpoint import Endpoint

__all__ = ["OutlierDetector", "OutlierPolicy"]


@dataclass(frozen=True, slots=True)
class OutlierPolicy:
    """Thresholds and durations for passive ejection (0 disables a check)."""

    consecutive_5xx: int = 5
    consecutive_connect_failures: int = 3
    base_ejection: float = 10.0
    max_ejection: float = 300.0
    max_ejected_percent: int = 50


class OutlierDetector:
    """Tracks request outcomes for the endpoints of one upstream."""

    def __init__(
        self,
        policy: OutlierPolicy,
        endpoints: Sequence[Endpoint],
        *,
        on_eject: Callable[[Endpoint, float], None] | None = None,
    ) -> None:
        self.policy = policy
        self.endpoints = endpoints
        self._on_eject = on_eject

    def success(self, ep: Endpoint) -> None:
        ep.consecutive_5xx = 0
        ep.consecutive_connect_failures = 0

    def server_error(self, ep: Endpoint, now: float) -> bool:
        """Record a 5xx response; True if it ejected the endpoint."""
        ep.consecutive_5xx += 1
        limit = self.policy.consecutive_5xx
        return limit > 0 and ep.consecutive_5xx >= limit and self._eject(ep, now)

    def connect_failure(self, ep: Endpoint, now: float) -> bool:
        """Record a failed connect; True if it ejected the endpoint."""
        ep.consecutive_connect_failures += 1
        limit = self.policy.consecutive_connect_failures
        return (
            limit > 0
            and ep.consecutive_connect_failures >= limit
            and self._eject(ep, now)
        )

    def _eject(self, ep: Endpoint, now: float) -> bool:
        if ep.ejected(now):
            return False
        ejected = sum(1 for e in self.endpoints if e.ejected(now))
        allowed = max(1, len(self.endpoints) * self.policy.max_ejected_percent // 100)
        if ejected >= allowed:
            return False
        policy = self.policy
        if ep.ejected_until and now - ep.ejected_until >= policy.max_ejection:
            ep.ejections = 0
        duration = min(policy.base_ejection * 2**ep.ejections, policy.max_ejection)
        ep.ejections += 1
        ep.ejected_until = now + duration
        ep.recover(ep.ejected_until)
        ep.consecutive_5xx = 0
        ep.consecutive_connect_failures = 0
        if self._on_eject is not None:
            self._on_eject(ep, duration)
        return True
