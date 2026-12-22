# SPDX-License-Identifier: Apache-2.0
"""Retries: idempotency rules, other endpoints, timeouts and the budget."""

from __future__ import annotations

import asyncio
import contextlib
from collections import Counter
from collections.abc import AsyncIterator

from shardnet.http.agent import HttpClient
from shardnet.http.message import Handler, Request, Response

from .helpers import (
    RunningGateway,
    client,
    closed_port,
    running_gateway,
    upstream_server,
)

hits: Counter[str] = Counter()


def handler(name: str, status: int) -> Handler:
    async def respond(request: Request) -> Response:
        body = await request.read()
        hits[name] += 1
        return Response(f"{name}:{body.decode()}".encode(), status=status)

    return respond


def config(ports: list[int], budget: str = "", retries: int = 2) -> str:
    endpoints = ", ".join(f'{{ address = "127.0.0.1:{p}" }}' for p in ports)
    return f"""
[[upstreams]]
name = "u"
endpoints = [{endpoints}]
[upstreams.outlier]
consecutive_5xx = 0
consecutive_connect_failures = 0
[upstreams.retry_budget]
{budget}

[[routes]]
name = "r"
upstream = "u"
retries = {retries}
retry_backoff = "0s"
response_timeout = "300ms"
"""


@contextlib.asynccontextmanager
async def setup(
    statuses: list[int],
    *,
    refused_first: bool = False,
    budget: str = "",
    retries: int = 2,
) -> AsyncIterator[tuple[RunningGateway, HttpClient]]:
    hits.clear()
    async with contextlib.AsyncExitStack() as stack:
        ports = [closed_port()] if refused_first else []
        for i, status in enumerate(statuses):
            up = await stack.enter_async_context(
                upstream_server(handler(f"e{i}", status))
            )
            ports.append(up.port)
        gw = await stack.enter_async_context(
            running_gateway(config(ports, budget, retries))
        )
        http = await stack.enter_async_context(client())
        yield gw, http


async def test_connect_failure_moves_to_the_next_endpoint() -> None:
    async with setup([200], refused_first=True) as (gw, http):
        response = await http.get(gw.url("/"))
        assert await response.read() == b"e0:"
        text = gw.metrics.render()
    assert 'gateway_retries_total{route="r",upstream="u"} 1' in text


async def test_post_is_retried_when_nothing_was_sent() -> None:
    async with setup([200], refused_first=True) as (gw, http):
        response = await http.post(gw.url("/"), body=b"payload")
        assert response.status == 200
        assert await response.read() == b"e0:payload"


async def test_idempotent_request_is_retried_on_a_retryable_status() -> None:
    async with setup([503, 200]) as (gw, http):
        response = await http.get(gw.url("/"))
        assert await response.read() == b"e1:"
    assert hits == {"e0": 1, "e1": 1}


async def test_non_idempotent_request_is_not_retried_once_sent() -> None:
    async with setup([503, 200]) as (gw, http):
        response = await http.post(gw.url("/"), body=b"x")
        assert response.status == 503
        assert await response.read() == b"e0:x"
    assert hits == {"e0": 1}


async def test_streamed_body_is_never_replayed() -> None:
    async with setup([503, 200]) as (gw, http):
        response = await http.put(gw.url("/"), body=b"x")
        assert response.status == 503
        await response.read()
    assert hits == {"e0": 1}


async def test_idempotent_request_without_a_body_is_retried() -> None:
    async with setup([503, 200]) as (gw, http):
        response = await http.put(gw.url("/"))
        assert response.status == 200
        await response.read()
    assert hits == {"e0": 1, "e1": 1}


async def test_each_retry_tries_a_different_endpoint() -> None:
    async with setup([502, 502, 502]) as (gw, http):
        response = await http.get(gw.url("/"))
        assert response.status == 502
        await response.read()
    assert hits == {"e0": 1, "e1": 1, "e2": 1}


async def test_statuses_outside_the_retry_list_are_returned() -> None:
    async with setup([500, 200]) as (gw, http):
        response = await http.get(gw.url("/"))
        assert response.status == 500
        await response.read()
    assert hits == {"e0": 1}


async def test_retries_can_be_disabled_per_route() -> None:
    async with setup([503, 200], retries=0) as (gw, http):
        response = await http.get(gw.url("/"))
        assert response.status == 503
        await response.read()
    assert hits == {"e0": 1}


async def test_timed_out_get_is_retried_elsewhere() -> None:
    release = asyncio.Event()

    async def stuck(request: Request) -> Response:
        hits["stuck"] += 1
        await release.wait()
        return Response(b"late")

    hits.clear()
    async with (
        upstream_server(stuck) as slow,
        upstream_server(handler("fast", 200)) as fast,
        running_gateway(config([slow.port, fast.port])) as gw,
        client() as http,
    ):
        response = await http.get(gw.url("/"))
        assert await response.read() == b"fast:"
        release.set()
    assert hits == {"stuck": 1, "fast": 1}


async def test_retry_budget_stops_retry_storms() -> None:
    budget = "ratio = 0.5\nmin_retries = 0"
    async with setup([503, 503], budget=budget) as (gw, http):
        for _ in range(10):
            await (await http.get(gw.url("/"))).read()
        status = gw.state.upstreams["u"].budget.status()
        text = gw.metrics.render()
    # Ten requests may cause at most five retries.
    assert status["requests"] == 10
    assert status["retries"] == 5
    assert sum(hits.values()) == 15
    assert 'gateway_retries_total{route="r",upstream="u"} 5' in text


EJECT_FAST = """
[[upstreams]]
name = "u"
endpoints = [{{ address = "127.0.0.1:{port}" }}]
[upstreams.outlier]
consecutive_5xx = 1
consecutive_connect_failures = 1
max_ejected_percent = 100

[[routes]]
name = "r"
upstream = "u"
retries = 2
retry_backoff = "0s"
"""


async def test_error_is_kept_when_it_ejects_the_last_endpoint() -> None:
    toml = EJECT_FAST.format(port=closed_port())
    async with running_gateway(toml) as gw, client() as http:
        response = await http.get(gw.url("/"))
        body = await response.json()
        ep = gw.state.upstreams["u"].endpoints[0]
        assert ep.ejections == 1
    assert response.status == 502
    assert body["error"]["detail"] == "could not connect to upstream 'u'"


async def test_response_is_kept_when_it_ejects_the_last_endpoint() -> None:
    async with (
        upstream_server(handler("only", 503)) as up,
        running_gateway(EJECT_FAST.format(port=up.port)) as gw,
        client() as http,
    ):
        hits.clear()
        response = await http.get(gw.url("/"))
        assert response.status == 503
        assert await response.read() == b"only:"
        text = gw.metrics.render()
    assert hits == {"only": 1}
    assert 'gateway_retries_total{route="r",upstream="u"}' not in text
