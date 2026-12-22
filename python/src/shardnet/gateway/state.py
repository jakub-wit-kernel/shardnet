# SPDX-License-Identifier: Apache-2.0
"""The gateway's runtime state, compiled from a validated config.

:class:`GatewayState` is everything a request needs: the route table
with each route's policies resolved, the upstream groups with their
endpoints, balancer, outlier detector, breaker and retry budget, and
the connection pools. It is built in one go from a
:class:`~.config.GatewayConfig` and then only read by the proxy (the
mutable parts are the counters inside endpoints, limiters and pools),
which is what makes reloading a matter of building a new state and
swapping one reference.

Building with ``previous`` carries runtime state over from the
generation being replaced, so a reload loses nothing it does not have
to: an endpoint whose upstream and address are unchanged keeps its
:class:`~.endpoint.Endpoint` object (health verdict, ejection, slow
start and in-flight count), its connection pool and its idle
connections; breakers, retry budgets, rate limiters and concurrency
limiters whose settings did not change are kept too, so a reload is not
a way around a limit. In-flight requests keep using the objects they
started with.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

from shardnet.common.netutil import format_address, parse_address

from .balancer import Balancer, ConsistentHash, HashKey, make_balancer
from .breaker import CircuitBreaker
from .cidr import CidrSet
from .concurrency import ConcurrencyLimiter
from .config import (
    GatewayConfig,
    RateLimitConfig,
    RouteConfig,
    UpstreamConfig,
    route_match,
)
from .endpoint import Endpoint
from .outlier import OutlierDetector, OutlierPolicy
from .pool import ConnectionPool
from .ratelimit import KeyedLimiter
from .retry import Backoff, RetryBudget
from .routing import Match, RouteTable

__all__ = ["EjectHook", "GatewayState", "Route", "UpstreamGroup"]

Clock = Callable[[], float]
EjectHook = Callable[[str, Endpoint, float], None]
"""Called with the upstream name, the endpoint and the ejection length."""


class UpstreamGroup:
    """An upstream's endpoints and the machinery that spreads and guards traffic."""

    def __init__(
        self,
        config: UpstreamConfig,
        endpoints: list[Endpoint],
        *,
        clock: Clock = time.monotonic,
        rng: random.Random | None = None,
        on_eject: EjectHook | None = None,
        previous: UpstreamGroup | None = None,
    ) -> None:
        self.name = config.name
        self.config = config
        self.endpoints = endpoints
        self.balancer: Balancer = make_balancer(
            config.balancer, endpoints, virtual_nodes=config.virtual_nodes, rng=rng
        )
        self.hash_key = (
            HashKey.parse(config.hash_key)
            if isinstance(self.balancer, ConsistentHash)
            else None
        )
        od = config.outlier
        policy = OutlierPolicy(
            consecutive_5xx=od.consecutive_5xx,
            consecutive_connect_failures=od.consecutive_connect_failures,
            base_ejection=od.base_ejection,
            max_ejection=od.max_ejection,
            max_ejected_percent=od.max_ejected_percent,
        )

        def ejected(ep: Endpoint, duration: float) -> None:
            if on_eject is not None:
                on_eject(self.name, ep, duration)

        self.outlier = OutlierDetector(policy, endpoints, on_eject=ejected)
        cb = config.circuit_breaker
        rb = config.retry_budget
        self.breaker: CircuitBreaker | None
        self.budget: RetryBudget
        if previous is not None and previous.config.circuit_breaker == cb:
            self.breaker = previous.breaker
        elif cb is None:
            self.breaker = None
        else:
            self.breaker = CircuitBreaker(
                failure_threshold=cb.failure_threshold,
                open_timeout=cb.open_timeout,
                half_open_requests=cb.half_open_requests,
                success_threshold=cb.success_threshold,
                clock=clock,
            )
        if previous is not None and previous.config.retry_budget == rb:
            self.budget = previous.budget
        else:
            self.budget = RetryBudget(
                ratio=rb.ratio,
                min_retries=rb.min_retries,
                window=rb.window,
                clock=clock,
            )

    def pick(self, now: float, tried: set[str], key: str | None) -> Endpoint | None:
        """An available endpoint, preferring ones this request has not tried."""
        available = [ep for ep in self.endpoints if ep.available(now)]
        if not available:
            return None
        fresh = [ep for ep in available if ep.key not in tried]
        return self.balancer.pick(fresh or available, now, key)

    def status(self, now: float) -> dict[str, Any]:
        return {
            "name": self.name,
            "balancer": self.balancer.name,
            "endpoints": [ep.status(now) for ep in self.endpoints],
            "available": sum(ep.available(now) for ep in self.endpoints),
            "circuit_breaker": None if self.breaker is None else self.breaker.status(),
            "retry_budget": self.budget.status(),
        }


@dataclass(eq=False)
class Route:
    """A route with its upstream and policies resolved."""

    config: RouteConfig
    match: Match
    upstream: UpstreamGroup
    allow: CidrSet
    deny: CidrSet
    limiter: KeyedLimiter | None
    limit_key: str
    concurrency: ConcurrencyLimiter | None
    backoff: Backoff

    @property
    def name(self) -> str:
        return self.config.name

    @property
    def allowed_methods(self) -> frozenset[str]:
        return frozenset(m.upper() for m in self.config.allowed_methods)

    def status(self) -> dict[str, Any]:
        cfg = self.config
        return {
            "name": cfg.name,
            "upstream": cfg.upstream,
            "hosts": cfg.hosts,
            "path_prefix": cfg.path_prefix,
            "path": cfg.path,
            "methods": cfg.methods,
            "rate_limit": cfg.rate_limit,
            "concurrency": None
            if self.concurrency is None
            else self.concurrency.status(),
        }


def _concurrency(rc: RouteConfig, before: Route | None) -> ConcurrencyLimiter | None:
    """The route's limiter, kept across a reload if its settings are unchanged."""
    if not rc.max_concurrent:
        return None
    if before is not None and before.concurrency is not None:
        old = before.config
        if (old.max_concurrent, old.queue, old.queue_timeout) == (
            rc.max_concurrent,
            rc.queue,
            rc.queue_timeout,
        ):
            return before.concurrency
    return ConcurrencyLimiter(rc.max_concurrent, rc.queue, rc.queue_timeout)


def _limiter(policy: RateLimitConfig) -> KeyedLimiter:
    return KeyedLimiter(
        policy.algorithm,
        limit=policy.limit,
        period=policy.period,
        burst=policy.burst,
        max_keys=policy.max_keys,
    )


class GatewayState:
    """One generation of compiled configuration."""

    def __init__(
        self,
        config: GatewayConfig,
        *,
        generation: int = 1,
        clock: Clock = time.monotonic,
        rng: random.Random | None = None,
        on_eject: EjectHook | None = None,
        previous: GatewayState | None = None,
    ) -> None:
        self.config = config
        self.generation = generation
        rng = rng or random.Random()  # noqa: S311 - balancing and jitter only
        self.loaded_at = time.time()
        self.trusted = CidrSet(config.trusted_proxies)
        self.allow = CidrSet(config.access.allow)
        self.deny = CidrSet(config.access.deny)
        self.pools: dict[str, ConnectionPool] = {}
        self.upstreams: dict[str, UpstreamGroup] = {}
        for up in config.upstreams:
            before = previous.upstreams.get(up.name) if previous else None
            known = {ep.key: ep for ep in before.endpoints} if before else {}
            endpoints = [
                self._endpoint(up, ep.address, ep.weight, known) for ep in up.endpoints
            ]
            for ep in endpoints:
                if ep.key not in self.pools:
                    self.pools[ep.key] = self._pool(up, ep, previous, clock)
            self.upstreams[up.name] = UpstreamGroup(
                up, endpoints, clock=clock, rng=rng, on_eject=on_eject, previous=before
            )
        old_policies = (
            {p.name: p for p in previous.config.rate_limits} if previous else {}
        )
        self.limiters: dict[str, KeyedLimiter] = {
            p.name: (
                previous.limiters[p.name]
                if previous is not None and old_policies.get(p.name) == p
                else _limiter(p)
            )
            for p in config.rate_limits
        }
        policies = {p.name: p for p in config.rate_limits}
        old_routes = {r.name: r for r in previous.routes} if previous else {}
        routes: list[tuple[Match, Route]] = []
        for rc in config.routes:
            policy = policies.get(rc.rate_limit) if rc.rate_limit else None
            matcher = route_match(rc)
            route = Route(
                config=rc,
                match=matcher,
                upstream=self.upstreams[rc.upstream],
                allow=CidrSet(rc.allow),
                deny=CidrSet(rc.deny),
                limiter=self.limiters[policy.name] if policy else None,
                limit_key=policy.key if policy else "ip",
                concurrency=_concurrency(rc, old_routes.get(rc.name)),
                backoff=Backoff(rc.retry_backoff, rc.retry_backoff_max, rng),
            )
            routes.append((matcher, route))
        self.routes: RouteTable[Route] = RouteTable(routes)

    @staticmethod
    def _endpoint(
        up: UpstreamConfig, address: str, weight: int, known: dict[str, Endpoint]
    ) -> Endpoint:
        host, port = parse_address(address)
        ep = known.get(format_address(host, port))
        if ep is None:
            return Endpoint(host, port, weight, slow_start=up.slow_start)
        ep.weight = weight
        ep.slow_start = up.slow_start
        return ep

    @staticmethod
    def _pool(
        up: UpstreamConfig,
        ep: Endpoint,
        previous: GatewayState | None,
        clock: Clock,
    ) -> ConnectionPool:
        pool = previous.pools.get(ep.key) if previous else None
        if pool is None:
            return ConnectionPool(
                ep.host,
                ep.port,
                max_idle=up.max_idle,
                idle_timeout=up.idle_timeout,
                clock=clock,
            )
        pool.max_idle = up.max_idle
        pool.idle_timeout = up.idle_timeout
        return pool

    def retire(self, successor: GatewayState) -> int:
        """Retire the pools ``successor`` dropped; return how many."""
        dropped = 0
        for key, pool in self.pools.items():
            if successor.pools.get(key) is not pool:
                pool.retire()
                dropped += 1
        return dropped

    def endpoints(self) -> Iterator[tuple[UpstreamGroup, Endpoint]]:
        for group in self.upstreams.values():
            for ep in group.endpoints:
                yield group, ep

    def status(self, now: float) -> dict[str, Any]:
        """A JSON-ready snapshot: routes, upstreams, endpoints and pools."""
        upstreams = []
        for group in self.upstreams.values():
            entry = group.status(now)
            for ep, ep_status in zip(group.endpoints, entry["endpoints"], strict=True):
                ep_status["connections"] = self.pools[ep.key].status()
            upstreams.append(entry)
        return {
            "generation": self.generation,
            "loaded_at": self.loaded_at,
            "routes": [route.status() for route in self.routes],
            "upstreams": upstreams,
        }
