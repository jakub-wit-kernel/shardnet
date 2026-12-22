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
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import ClassVar, Literal

from shardnet.http.headers import Headers

from .endpoint import Endpoint
from .hashring import HashRing

__all__ = [
    "BALANCERS",
    "Balancer",
    "ConsistentHash",
    "HashKey",
    "LeastConnections",
    "PowerOfTwoChoices",
    "RoundRobin",
    "SmoothWeighted",
    "make_balancer",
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


@dataclass(frozen=True, slots=True)
class HashKey:
    """Where a request's consistent-hashing key comes from.

    Spelled ``ip`` (the derived client address), ``header:<name>`` or
    ``cookie:<name>`` in configuration.
    """

    source: Literal["ip", "header", "cookie"]
    name: str = ""

    @classmethod
    def parse(cls, text: str) -> HashKey:
        kind, _, name = text.partition(":")
        kind = kind.strip().lower()
        name = name.strip()
        if kind == "ip" and not name:
            return cls("ip")
        if kind == "header" and name:
            return cls("header", name)
        if kind == "cookie" and name:
            return cls("cookie", name)
        raise ValueError(
            f"invalid hash key {text!r} (use ip, header:<name> or cookie:<name>)"
        )

    def extract(
        self, client_ip: str, headers: Headers, cookies: dict[str, str]
    ) -> str | None:
        """The key for one request, or None when it has none."""
        if self.source == "ip":
            return client_ip
        if self.source == "header":
            return headers.get(self.name)
        return cookies.get(self.name)

    def __str__(self) -> str:
        return self.source if self.source == "ip" else f"{self.source}:{self.name}"


class ConsistentHash(Balancer):
    """Requests with the same key go to the same endpoint.

    The ring holds every configured endpoint, available or not, so an
    endpoint going down only moves its own keys, and they come back to
    it when it recovers. Requests without a key fall back to
    round-robin.
    """

    name = "consistent_hash"

    def __init__(self, endpoints: Iterable[Endpoint], virtual_nodes: int = 160) -> None:
        eps = list(endpoints)
        self.ring = HashRing(((e.key, e.weight) for e in eps), virtual_nodes)
        self._fallback = RoundRobin()

    def pick(
        self, candidates: Sequence[Endpoint], now: float, key: str | None = None
    ) -> Endpoint:
        if key is not None:
            by_key = {ep.key: ep for ep in candidates}
            owner = self.ring.lookup(key, by_key.__contains__)
            if owner is not None:
                return by_key[owner]
        return self._fallback.pick(candidates, now)


BALANCERS = (
    RoundRobin.name,
    SmoothWeighted.name,
    LeastConnections.name,
    PowerOfTwoChoices.name,
    ConsistentHash.name,
)


def make_balancer(
    name: str,
    endpoints: Sequence[Endpoint],
    *,
    virtual_nodes: int = 160,
    rng: random.Random | None = None,
) -> Balancer:
    """The balancer called ``name`` (one of :data:`BALANCERS`)."""
    if name == RoundRobin.name:
        return RoundRobin()
    if name == SmoothWeighted.name:
        return SmoothWeighted()
    if name == LeastConnections.name:
        return LeastConnections()
    if name == PowerOfTwoChoices.name:
        return PowerOfTwoChoices(rng)
    if name == ConsistentHash.name:
        return ConsistentHash(endpoints, virtual_nodes)
    raise ValueError(f"unknown balancer {name!r} (choose from {', '.join(BALANCERS)})")
