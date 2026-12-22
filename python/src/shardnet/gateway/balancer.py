# SPDX-License-Identifier: Apache-2.0
"""Load-balancing policies: which endpoint gets the next request.

A balancer is handed the endpoints that may take a request right now
(available, and not already tried by this request) and returns one.
Filtering happens before the balancer runs, so every policy sees the
same view of health and none has to know about ejections or retries.

Policies keep only small per-endpoint counters, keyed by endpoint key,
so they behave sensibly when the candidate set shrinks or grows
between calls.
"""

from __future__ import annotations

import abc
import random
from collections.abc import Sequence
from typing import ClassVar

from .endpoint import Endpoint

__all__ = [
    "Balancer",
    "LeastConnections",
    "PowerOfTwoChoices",
    "RoundRobin",
    "SmoothWeighted",
]


class Balancer(abc.ABC):
    """Picks one endpoint out of a non-empty candidate list."""

    name: ClassVar[str]

    @abc.abstractmethod
    def pick(
        self, candidates: Sequence[Endpoint], now: float, key: str | None = None
    ) -> Endpoint:
        """Choose an endpoint; ``key`` is the request's hash key, if any."""


class RoundRobin(Balancer):
    """Each candidate in turn, ignoring weights."""

    name = "round_robin"

    def __init__(self) -> None:
        self._next = 0

    def pick(
        self, candidates: Sequence[Endpoint], now: float, key: str | None = None
    ) -> Endpoint:
        choice = candidates[self._next % len(candidates)]
        self._next = (self._next + 1) % (1 << 30)
        return choice


class SmoothWeighted(Balancer):
    """Smooth weighted round-robin, as in nginx.

    Every pick raises each candidate's running score by its effective
    weight, takes the highest score and lowers it by the total. Weights
    5:1:1 give ``a a b a c a a`` instead of five ``a`` in a row, and
    slow start (a changing effective weight) just works.
    """

    name = "weighted_round_robin"

    def __init__(self) -> None:
        self._current: dict[str, float] = {}

    def pick(
        self, candidates: Sequence[Endpoint], now: float, key: str | None = None
    ) -> Endpoint:
        total = 0.0
        best: Endpoint | None = None
        best_score = 0.0
        for ep in candidates:
            weight = ep.effective_weight(now)
            score = self._current.get(ep.key, 0.0) + weight
            self._current[ep.key] = score
            total += weight
            if best is None or score > best_score:
                best, best_score = ep, score
        if best is None:
            raise ValueError("pick() needs at least one candidate")
        self._current[best.key] = best_score - total
        return best


class LeastConnections(Balancer):
    """The candidate with the fewest requests in flight per unit of weight.

    Ties are broken by rotating the starting point, so idle endpoints
    share light traffic instead of the first one taking all of it.
    """

    name = "least_connections"

    def __init__(self) -> None:
        self._offset = 0

    def pick(
        self, candidates: Sequence[Endpoint], now: float, key: str | None = None
    ) -> Endpoint:
        n = len(candidates)
        start = self._offset % n
        self._offset = (self._offset + 1) % (1 << 30)
        best = candidates[start]
        best_load = best.load(now)
        for i in range(1, n):
            ep = candidates[(start + i) % n]
            load = ep.load(now)
            if load < best_load:
                best, best_load = ep, load
        return best


class PowerOfTwoChoices(Balancer):
    """Two random candidates; the less loaded one wins.

    Nearly as good as least-connections at spreading load, and unlike it
    does not stampede a freshly idle endpoint when many gateways (or
    worker processes) each see a stale picture of the load.
    """

    name = "random_two_choices"

    def __init__(self, rng: random.Random | None = None) -> None:
        self._rng = rng or random.Random()  # noqa: S311 - not for security

    def pick(
        self, candidates: Sequence[Endpoint], now: float, key: str | None = None
    ) -> Endpoint:
        if len(candidates) == 1:
            return candidates[0]
        a, b = self._rng.sample(range(len(candidates)), 2)
        first, second = candidates[a], candidates[b]
        return first if first.load(now) <= second.load(now) else second
