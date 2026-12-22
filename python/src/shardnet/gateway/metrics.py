# SPDX-License-Identifier: Apache-2.0
"""Prometheus metrics for the gateway, on :mod:`shardnet.runtime.metrics`.

Counters and histograms are updated as requests finish. Figures that
already live elsewhere (open client connections, endpoint health,
breaker states) are read at scrape time by collectors, so they are
never stale and never copied on the request path.

Label values come from the configuration (route and upstream names)
or from small fixed sets (status classes), never from requests, so the
number of series stays bounded.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterable

from shardnet.runtime.metrics import (
    Counter,
    Gauge,
    Histogram,
    MetricFamily,
    Registry,
    Sample,
)

from .breaker import BreakerState
from .endpoint import Endpoint
from .state import GatewayState

__all__ = ["NO_ROUTE", "GatewayMetrics", "status_class"]

NO_ROUTE = "-"
"""Route and upstream label for requests that never got that far."""

_BREAKER_VALUE = {
    BreakerState.CLOSED: 0,
    BreakerState.HALF_OPEN: 1,
    BreakerState.OPEN: 2,
}


def status_class(status: int) -> str:
    return f"{status // 100}xx" if 100 <= status <= 599 else "other"


class GatewayMetrics:
    """Every metric the gateway exports, in one registry."""

    def __init__(self, registry: Registry | None = None) -> None:
        self.registry = registry or Registry()
        reg = self.registry
        self.requests = Counter(
            "gateway_requests_total",
            "Requests by route, response status class and upstream.",
            ["route", "status_class", "upstream"],
            registry=reg,
        )
        self.duration = Histogram(
            "gateway_request_duration_seconds",
            "Time from request head to the end of the response body.",
            ["route"],
            registry=reg,
        )
        self.upstream_latency = Histogram(
            "gateway_upstream_response_seconds",
            "Time from sending a request upstream to its response head.",
            ["upstream"],
            registry=reg,
        )
        self.retries = Counter(
            "gateway_retries_total",
            "Upstream attempts beyond the first.",
            ["route", "upstream"],
            registry=reg,
        )
        self.ejections = Counter(
            "gateway_ejections_total",
            "Endpoints ejected by outlier detection.",
            ["upstream"],
            registry=reg,
        )
        self.rejected = Counter(
            "gateway_rejected_total",
            "Requests refused by a policy before reaching an upstream.",
            ["route", "reason"],
            registry=reg,
        )
        self.active_requests = Gauge(
            "gateway_active_requests", "Requests being proxied.", registry=reg
        )
        self.active_tunnels = Gauge(
            "gateway_active_tunnels",
            "Upgraded connections being tunnelled.",
            registry=reg,
        )
        self.reloads = Counter(
            "gateway_config_reloads_total",
            "Configuration reloads by result.",
            ["result"],
            registry=reg,
        )

    def observe(self, route: str, upstream: str, status: int, seconds: float) -> None:
        """Record one finished request."""
        self.requests.labels(route, status_class(status), upstream).inc()
        self.duration.labels(route).observe(seconds)

    def ejected(self, upstream: str, endpoint: Endpoint, duration: float) -> None:
        """An :data:`~.state.EjectHook` counting ejections."""
        self.ejections.labels(upstream).inc()

    def watch(
        self,
        state: Callable[[], GatewayState],
        connections: Callable[[], int],
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Export live figures read from ``state()`` and ``connections()``."""

        def collect() -> Iterable[MetricFamily]:
            current = state()
            now = clock()
            available: list[Sample] = []
            inflight: list[Sample] = []
            breakers: list[Sample] = []
            for group, ep in current.endpoints():
                labels = (("upstream", group.name), ("endpoint", ep.key))
                available.append(
                    Sample(
                        "gateway_endpoint_available", labels, float(ep.available(now))
                    )
                )
                inflight.append(
                    Sample("gateway_endpoint_inflight", labels, float(ep.inflight))
                )
            for group in current.upstreams.values():
                if group.breaker is not None:
                    value = _BREAKER_VALUE[group.breaker.state]
                    breakers.append(
                        Sample(
                            "gateway_circuit_breaker_state",
                            (("upstream", group.name),),
                            float(value),
                        )
                    )
            return [
                MetricFamily(
                    "gateway_active_connections",
                    "gauge",
                    "Open client connections.",
                    [Sample("gateway_active_connections", (), float(connections()))],
                ),
                MetricFamily(
                    "gateway_endpoint_available",
                    "gauge",
                    "1 if the endpoint takes traffic (healthy, not ejected).",
                    available,
                ),
                MetricFamily(
                    "gateway_endpoint_inflight",
                    "gauge",
                    "Requests in flight per endpoint.",
                    inflight,
                ),
                MetricFamily(
                    "gateway_circuit_breaker_state",
                    "gauge",
                    "Circuit breaker state: 0 closed, 1 half-open, 2 open.",
                    breakers,
                ),
                MetricFamily(
                    "gateway_config_generation",
                    "gauge",
                    "Generation of the active configuration.",
                    [
                        Sample(
                            "gateway_config_generation", (), float(current.generation)
                        )
                    ],
                ),
            ]

        self.registry.add_collector(collect)

    def render(self) -> str:
        return self.registry.render()
