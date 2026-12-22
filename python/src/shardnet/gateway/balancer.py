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
from collections.abc import Sequence
from typing import ClassVar

from .endpoint import Endpoint

__all__ = ["Balancer", "RoundRobin", "SmoothWeighted"]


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
