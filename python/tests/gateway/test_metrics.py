# SPDX-License-Identifier: Apache-2.0
"""Gateway metrics: counters, histograms and scrape-time collectors."""

from __future__ import annotations

import tomllib

import pytest

from shardnet.gateway.config import parse_config
from shardnet.gateway.metrics import GatewayMetrics, status_class
from shardnet.gateway.state import GatewayState

CONFIG = """
[[upstreams]]
name = "api"
endpoints = [{ address = "127.0.0.1:9001" }, { address = "127.0.0.1:9002" }]
[upstreams.circuit_breaker]
failure_threshold = 1
"""


@pytest.mark.parametrize(
    ("status", "label"),
    [(200, "2xx"), (304, "3xx"), (429, "4xx"), (504, "5xx"), (99, "other")],
)
def test_status_class(status: int, label: str) -> None:
    assert status_class(status) == label


def test_requests_and_latency_are_recorded() -> None:
    metrics = GatewayMetrics()
    metrics.observe("api", "backend", 200, 0.003)
    metrics.observe("api", "backend", 201, 0.004)
    metrics.observe("api", "-", 404, 0.0001)
    text = metrics.render()
    assert (
        'gateway_requests_total{route="api",status_class="2xx",upstream="backend"} 2'
        in text
    )
    assert (
        'gateway_requests_total{route="api",status_class="4xx",upstream="-"} 1' in text
    )
    assert 'gateway_request_duration_seconds_count{route="api"} 3' in text
    assert 'gateway_request_duration_seconds_bucket{route="api",le="0.005"} 3' in text


def test_collectors_report_live_state() -> None:
    state = GatewayState(parse_config(tomllib.loads(CONFIG)), generation=4)
    metrics = GatewayMetrics()
    connections = [3]
    metrics.watch(lambda: state, lambda: connections[0], clock=lambda: 0.0)
    group = state.upstreams["api"]
    group.endpoints[0].inflight = 2
    group.endpoints[1].healthy = False
    assert group.breaker is not None
    ticket = group.breaker.acquire()
    assert ticket is not None
    group.breaker.record(ticket, success=False)
    text = metrics.render()
    assert "gateway_active_connections 3" in text
    assert (
        'gateway_endpoint_available{upstream="api",endpoint="127.0.0.1:9001"} 1' in text
    )
    assert (
        'gateway_endpoint_available{upstream="api",endpoint="127.0.0.1:9002"} 0' in text
    )
    assert (
        'gateway_endpoint_inflight{upstream="api",endpoint="127.0.0.1:9001"} 2' in text
    )
    assert 'gateway_circuit_breaker_state{upstream="api"} 2' in text
    assert "gateway_config_generation 4" in text
    connections[0] = 1
    assert "gateway_active_connections 1" in metrics.render()


def test_every_family_has_help_and_type() -> None:
    metrics = GatewayMetrics()
    metrics.retries.labels("r", "u").inc()
    metrics.ejections.labels("u").inc()
    metrics.reloads.labels("ok").inc()
    text = metrics.render()
    for name in (
        "gateway_retries_total",
        "gateway_ejections_total",
        "gateway_config_reloads_total",
    ):
        assert f"# TYPE {name} counter" in text
        assert f"# HELP {name} " in text
