# SPDX-License-Identifier: Apache-2.0
"""Circuit breaking and passive outlier ejection on live traffic."""

from __future__ import annotations

from collections import Counter

from shardnet.gateway.breaker import BreakerState
from shardnet.http.agent import HttpClient
from shardnet.http.message import Request, Response

from .helpers import FakeClock, client, running_gateway, upstream_server, upstream_toml


async def fetch(http: HttpClient, url: str) -> int:
    """GET ``url``, read the body (freeing the connection), return the status."""
    response = await http.get(url)
    await response.read()
    return response.status


ROUTE = '[[routes]]\nname = "r"\nupstream = "u"\nretries = 0\n'


class Flaky:
    """An upstream answering with a status that tests can change."""

    def __init__(self, status: int) -> None:
        self.status = status
        self.calls = 0

    async def __call__(self, request: Request) -> Response:
        self.calls += 1
        return Response(b"x", status=self.status)


BREAKER = """
[upstreams.outlier]
consecutive_5xx = 0
consecutive_connect_failures = 0
[upstreams.circuit_breaker]
failure_threshold = 3
open_timeout = "30s"
half_open_requests = 1
success_threshold = 2
"""


async def test_breaker_opens_rejects_and_recovers() -> None:
    clock = FakeClock()
    flaky = Flaky(500)
    async with (
        upstream_server(flaky) as up,
        running_gateway(
            upstream_toml("u", up.port, extra=BREAKER) + ROUTE, clock
        ) as gw,
        client() as http,
    ):
        breaker = gw.state.upstreams["u"].breaker
        assert breaker is not None
        for _ in range(3):
            assert await fetch(http, gw.url("/")) == 500
        assert breaker.state is BreakerState.OPEN
        refused = await http.get(gw.url("/"))
        body = await refused.json()
        assert refused.status == 503
        assert refused.headers.get("retry-after") == "30"
        assert body["error"]["detail"] == "circuit breaker for upstream 'u' is open"
        assert flaky.calls == 3

        clock.advance(30)
        flaky.status = 200
        assert await fetch(http, gw.url("/")) == 200
        assert breaker.state is BreakerState.HALF_OPEN
        assert await fetch(http, gw.url("/")) == 200
        assert breaker.state is BreakerState.CLOSED
        text = gw.metrics.render()
    assert 'gateway_rejected_total{route="r",reason="circuit_open"} 1' in text


async def test_failed_trial_reopens_the_breaker() -> None:
    clock = FakeClock()
    flaky = Flaky(502)
    async with (
        upstream_server(flaky) as up,
        running_gateway(
            upstream_toml("u", up.port, extra=BREAKER) + ROUTE, clock
        ) as gw,
        client() as http,
    ):
        breaker = gw.state.upstreams["u"].breaker
        assert breaker is not None
        for _ in range(3):
            await (await http.get(gw.url("/"))).read()
        clock.advance(30)
        assert await fetch(http, gw.url("/")) == 502
        assert breaker.state is BreakerState.OPEN
        assert await fetch(http, gw.url("/")) == 503
        assert flaky.calls == 4


def ejecting(ports: tuple[int, int], balancer: str = "round_robin") -> str:
    a, b = ports
    return f"""
[[upstreams]]
name = "u"
slow_start = "10s"
balancer = "{balancer}"
endpoints = [{{ address = "127.0.0.1:{a}" }}, {{ address = "127.0.0.1:{b}" }}]
[upstreams.outlier]
consecutive_5xx = 2
base_ejection = "30s"
max_ejection = "5m"
max_ejected_percent = 50
{ROUTE}
"""


async def test_consecutive_5xx_eject_an_endpoint_with_backoff() -> None:
    clock = FakeClock()
    bad, good = Flaky(500), Flaky(200)
    async with (
        upstream_server(bad) as up_bad,
        upstream_server(good) as up_good,
        running_gateway(ejecting((up_bad.port, up_good.port)), clock) as gw,
        client() as http,
    ):
        statuses: Counter[int] = Counter()
        for _ in range(10):
            statuses[await fetch(http, gw.url("/"))] += 1
        assert bad.calls == 2
        assert statuses == {500: 2, 200: 8}
        ep = gw.state.upstreams["u"].endpoints[0]
        assert ep.ejected(clock())
        assert ep.ejected_until - clock() == 30

        # The ejection ends; the endpoint is still failing and goes back
        # out for twice as long.
        clock.advance(30)
        for _ in range(40):
            await (await http.get(gw.url("/"))).read()
        assert bad.calls == 4
        assert ep.ejected_until - clock() == 60
        text = gw.metrics.render()
    assert 'gateway_ejections_total{upstream="u"} 2' in text


async def test_recovered_endpoint_ramps_up_with_slow_start() -> None:
    clock = FakeClock()
    first, second = Flaky(500), Flaky(200)
    async with (
        upstream_server(first) as a,
        upstream_server(second) as b,
        running_gateway(
            ejecting((a.port, b.port), "weighted_round_robin"), clock
        ) as gw,
        client() as http,
    ):
        for _ in range(4):
            await (await http.get(gw.url("/"))).read()
        ep = gw.state.upstreams["u"].endpoints[0]
        assert ep.ejected(clock())
        first.status = 200
        first.calls = 0
        clock.advance(31)  # one second into the ten-second ramp
        assert ep.slow_start_factor(clock()) == 0.1
        assert ep.available(clock())
        for _ in range(22):
            await (await http.get(gw.url("/"))).read()
        # At a tenth of its weight it gets about one request in eleven.
        assert 1 <= first.calls <= 2
        clock.advance(10)
        first.calls = second.calls = 0
        for _ in range(20):
            await (await http.get(gw.url("/"))).read()
        assert 9 <= first.calls <= 11
        assert first.calls + second.calls == 20
