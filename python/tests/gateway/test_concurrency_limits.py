# SPDX-License-Identifier: Apache-2.0
"""Per-route concurrency limits through the gateway: queueing and shedding."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator

from shardnet.gateway.paths import normalize
from shardnet.http.agent import ClientResponse, HttpClient
from shardnet.http.headers import Headers
from shardnet.http.message import Request, Response

from .helpers import (
    TIMEOUT,
    RunningGateway,
    client,
    running_gateway,
    upstream_server,
    upstream_toml,
    wait_for,
)


class Gate:
    """An upstream whose requests block until released."""

    def __init__(self) -> None:
        self.entered = 0
        self.release = asyncio.Event()

    async def __call__(self, request: Request) -> Response:
        self.entered += 1
        await self.release.wait()
        return Response(b"done")


@contextlib.asynccontextmanager
async def limited(
    gate: Gate, queue: int, wait: str = "5s"
) -> AsyncIterator[tuple[RunningGateway, HttpClient]]:
    routes = f"""
[[routes]]
name = "r"
upstream = "u"
max_concurrent = 1
queue = {queue}
queue_timeout = "{wait}"
"""
    async with (
        upstream_server(gate) as up,
        running_gateway(upstream_toml("u", up.port) + routes) as gw,
        client() as http,
    ):
        yield gw, http


def background(http: HttpClient, url: str) -> asyncio.Task[ClientResponse]:
    return asyncio.create_task(http.get(url))


async def test_requests_over_the_limit_are_shed() -> None:
    gate = Gate()
    async with limited(gate, queue=0) as (gw, http):
        first = background(http, gw.url("/"))
        await wait_for(lambda: gate.entered == 1)
        shed = await http.get(gw.url("/"))
        body = await shed.json()
        gate.release.set()
        assert await (await first).read() == b"done"
        text = gw.metrics.render()
    assert shed.status == 503
    assert shed.headers.get("retry-after") == "1"
    assert body["error"]["detail"] == "route is at its concurrency limit"
    assert 'gateway_rejected_total{route="r",reason="concurrency"} 1' in text


async def test_queued_requests_run_when_a_slot_frees() -> None:
    gate = Gate()
    async with limited(gate, queue=1) as (gw, http):
        first = background(http, gw.url("/"))
        await wait_for(lambda: gate.entered == 1)
        queued = background(http, gw.url("/"))
        route = gw.state.routes.match("h", normalize("/"), "GET", Headers())
        assert route is not None
        assert route.concurrency is not None
        limiter = route.concurrency
        await wait_for(lambda: limiter.waiting == 1)
        shed = await http.get(gw.url("/"))
        await shed.read()
        assert shed.status == 503
        assert gate.entered == 1
        gate.release.set()
        assert await (await asyncio.wait_for(first, TIMEOUT)).read() == b"done"
        assert await (await asyncio.wait_for(queued, TIMEOUT)).read() == b"done"
        assert limiter.active == 0
    assert gate.entered == 2


async def test_queue_wait_times_out() -> None:
    gate = Gate()
    async with limited(gate, queue=1, wait="50ms") as (gw, http):
        first = background(http, gw.url("/"))
        await wait_for(lambda: gate.entered == 1)
        late = await http.get(gw.url("/"))
        body = await late.json()
        gate.release.set()
        await (await first).read()
    assert late.status == 503
    assert body["error"]["detail"] == "timed out waiting for a free slot on this route"


async def test_slots_are_held_until_the_body_is_sent() -> None:
    more = asyncio.Event()

    async def chunks() -> AsyncIterator[bytes]:
        yield b"a"
        await more.wait()
        yield b"b"

    async def streaming(request: Request) -> Response:
        return Response.streaming(chunks())

    routes = '[[routes]]\nname = "r"\nupstream = "u"\nmax_concurrent = 1\n'
    async with (
        upstream_server(streaming) as up,
        running_gateway(upstream_toml("u", up.port) + routes) as gw,
        client() as http,
    ):
        response = await http.get(gw.url("/"))
        busy = await http.get(gw.url("/"))
        await busy.read()
        assert busy.status == 503
        more.set()
        assert await response.read() == b"ab"
        again = await http.get(gw.url("/"))
        more.set()
        assert await again.read() == b"ab"
