# SPDX-License-Identifier: Apache-2.0
"""The gateway service: listeners, lifecycle and graceful drain."""

from __future__ import annotations

import asyncio
import contextlib
import tomllib
from collections.abc import AsyncIterator

from shardnet.common.lifecycle import Service
from shardnet.gateway.config import parse_config
from shardnet.gateway.service import GatewayService
from shardnet.http.message import Request, Response

from .helpers import TIMEOUT, client, upstream_server, upstream_toml, wait_for


def config_text(port: int, listeners: int = 1, extra: str = "") -> str:
    tables = '[[listeners]]\naddress = "127.0.0.1:0"\n' * listeners
    return (
        tables
        + "[admin]\nenabled = false\n"
        + upstream_toml("u", port, extra=extra)
        + '[[routes]]\nname = "r"\nupstream = "u"\n'
    )


@contextlib.asynccontextmanager
async def running(text: str) -> AsyncIterator[GatewayService]:
    service = GatewayService(parse_config(tomllib.loads(text)))
    await service.start()
    try:
        yield service
    finally:
        await service.stop(1.0)


async def hello(request: Request) -> Response:
    return Response(b"hello")


async def test_service_protocol_and_every_listener_serves() -> None:
    async with (
        upstream_server(hello) as up,
        running(config_text(up.port, listeners=2)) as svc,
    ):
        assert isinstance(svc, Service)
        assert len(set(svc.ports)) == 2
        async with client() as http:
            for port in svc.ports:
                response = await http.get(f"http://127.0.0.1:{port}/")
                assert await response.read() == b"hello"
        text = svc.metrics.render()
    assert "gateway_active_connections" in text
    assert "gateway_config_generation 1" in text


async def test_stop_drains_requests_in_flight() -> None:
    release = asyncio.Event()
    entered = asyncio.Event()

    async def slow(request: Request) -> Response:
        entered.set()
        await release.wait()
        return Response(b"finished")

    async with upstream_server(slow) as up:
        service = GatewayService(parse_config(tomllib.loads(config_text(up.port))))
        await service.start()
        port = service.ports[0]
        async with client() as http:
            pending = asyncio.create_task(http.get(f"http://127.0.0.1:{port}/"))
            await asyncio.wait_for(entered.wait(), TIMEOUT)
            stopping = asyncio.create_task(service.stop(5.0))
            await wait_for(lambda: service.listeners[0].draining)
            release.set()
            response = await asyncio.wait_for(pending, TIMEOUT)
            assert await response.read() == b"finished"
            await asyncio.wait_for(stopping, TIMEOUT)
    assert all(pool.retired for pool in service.current().pools.values())


async def test_health_checks_run_with_the_service() -> None:
    probes = 0

    async def health(request: Request) -> Response:
        nonlocal probes
        probes += 1
        return Response(b"", status=503)

    check = '[upstreams.health_check]\npath = "/h"\ninterval = "10ms"\nfall = 1\n'
    async with (
        upstream_server(health) as up,
        running(config_text(up.port, extra=check)) as svc,
    ):
        ep = svc.current().upstreams["u"].endpoints[0]
        await wait_for(lambda: not ep.healthy)
    assert probes >= 1


async def test_listener_settings_reach_the_http_server() -> None:
    text = config_text(1).replace(
        'address = "127.0.0.1:0"\n',
        'address = "127.0.0.1:0"\nidle_timeout = "7s"\nmax_requests = 3\n',
    )
    service = GatewayService(parse_config(tomllib.loads(text)))
    (server,) = service.listeners
    assert server.config.idle_timeout == 7.0
    assert server.config.max_requests == 3
    assert server.config.server_name is None
    assert server.config.limits.max_body is None
