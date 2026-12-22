# SPDX-License-Identifier: Apache-2.0
"""Active health checks: probes, rise and fall thresholds, and the checker."""

from __future__ import annotations

import asyncio

import pytest

from shardnet.gateway.config import HealthCheckConfig
from shardnet.gateway.endpoint import Endpoint
from shardnet.gateway.health import USER_AGENT, HealthChecker, probe, record_result
from shardnet.http.message import Request, Response

from .helpers import (
    FakeClock,
    client,
    closed_port,
    running_gateway,
    upstream_server,
    upstream_toml,
    wait_for,
)

CHECK = HealthCheckConfig(
    path="/health",
    interval=0.02,
    timeout=0.5,
    expected_status=[200, 204],
    rise=2,
    fall=3,
)


class Probed:
    """An upstream whose health endpoint answers with a settable status."""

    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.probes: list[Request] = []
        self.hang = False
        self.traffic = 0

    async def __call__(self, request: Request) -> Response:
        if request.path == "/health":
            self.probes.append(request)
            if self.hang:
                await asyncio.Event().wait()
            return Response(b"", status=self.status)
        self.traffic += 1
        return Response(b"app")


def test_fall_threshold_takes_an_endpoint_out() -> None:
    ep = Endpoint("h", 1)
    assert record_result(ep, False, CHECK, 0.0) is None
    assert record_result(ep, False, CHECK, 0.0) is None
    assert record_result(ep, True, CHECK, 0.0) is None  # streak broken
    assert ep.healthy
    for _ in range(2):
        assert record_result(ep, False, CHECK, 0.0) is None
    assert record_result(ep, False, CHECK, 0.0) is False
    assert not ep.healthy
    assert record_result(ep, False, CHECK, 0.0) is None


def test_rise_threshold_brings_it_back_with_slow_start() -> None:
    ep = Endpoint("h", 1, slow_start=10.0)
    ep.healthy = False
    assert record_result(ep, True, CHECK, 5.0) is None
    assert record_result(ep, False, CHECK, 5.0) is None
    assert record_result(ep, True, CHECK, 6.0) is None
    assert record_result(ep, True, CHECK, 7.0) is True
    assert ep.healthy
    assert ep.recovered_at == 7.0
    assert ep.slow_start_factor(12.0) == 0.5


async def test_probe_expects_a_listed_status() -> None:
    target = Probed()
    async with upstream_server(target) as up:
        ep = Endpoint("127.0.0.1", up.port)
        assert await probe(ep, CHECK)
        target.status = 204
        assert await probe(ep, CHECK)
        target.status = 503
        assert not await probe(ep, CHECK)
    request = target.probes[0]
    assert request.method == "GET"
    assert request.headers.get("user-agent") == USER_AGENT
    assert request.headers.get("host") == ep.key


async def test_probe_uses_the_configured_host() -> None:
    target = Probed()
    check = HealthCheckConfig(path="/health", host="svc.internal")
    async with upstream_server(target) as up:
        assert await probe(Endpoint("127.0.0.1", up.port), check)
    assert target.probes[0].headers.get("host") == "svc.internal"


async def test_probe_fails_on_refusal_and_timeout() -> None:
    assert not await probe(Endpoint("127.0.0.1", closed_port()), CHECK)
    target = Probed()
    target.hang = True
    fast = HealthCheckConfig(path="/health", timeout=0.05)
    async with upstream_server(target) as up:
        assert not await probe(Endpoint("127.0.0.1", up.port), fast)


HEALTHY_UPSTREAM = """
[upstreams.health_check]
path = "/health"
interval = "20ms"
timeout = "500ms"
rise = 2
fall = 2
"""

ROUTE = '[[routes]]\nname = "r"\nupstream = "u"\n'


async def test_checker_follows_endpoint_health_and_steers_traffic() -> None:
    sick, well = Probed(), Probed()
    clock = FakeClock()
    async with (
        upstream_server(sick) as a,
        upstream_server(well) as b,
        running_gateway(
            upstream_toml("u", a.port, b.port, extra=HEALTHY_UPSTREAM) + ROUTE, clock
        ) as gw,
        client() as http,
    ):
        checker = HealthChecker(gw.state, clock=clock)
        checker.start()
        try:
            bad = gw.state.upstreams["u"].endpoints[0]
            sick.status = 500
            await wait_for(lambda: not bad.healthy)
            for _ in range(6):
                await (await http.get(gw.url("/app"))).read()
            assert sick.traffic == 0
            assert well.traffic == 6
            sick.status = 200
            await wait_for(lambda: bad.healthy)
            for _ in range(6):
                await (await http.get(gw.url("/app"))).read()
            assert sick.traffic == 3
        finally:
            await checker.stop()
    assert checker.rounds >= 4


async def test_upstreams_without_checks_are_left_alone() -> None:
    async with running_gateway(upstream_toml("u", closed_port()) + ROUTE) as gw:
        checker = HealthChecker(gw.state)
        checker.start()
        await checker.check_once(gw.state.upstreams["u"])
        await checker.stop()
        assert checker.rounds == 0
        assert gw.state.upstreams["u"].endpoints[0].healthy


@pytest.mark.parametrize("passes", [True, False])
async def test_check_once_records_every_endpoint(passes: bool) -> None:
    target = Probed(200 if passes else 500)
    async with (
        upstream_server(target) as up,
        running_gateway(
            upstream_toml("u", up.port, closed_port(), extra=HEALTHY_UPSTREAM) + ROUTE
        ) as gw,
    ):
        checker = HealthChecker(gw.state)
        group = gw.state.upstreams["u"]
        await checker.check_once(group)
        await checker.check_once(group)
    reachable, refused = group.endpoints
    assert reachable.healthy is passes
    assert not refused.healthy
