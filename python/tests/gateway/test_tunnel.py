# SPDX-License-Identifier: Apache-2.0
"""WebSocket and other upgrades tunnelled through the gateway after a 101."""

from __future__ import annotations

import asyncio

from shardnet.http.agent import connect_websocket
from shardnet.http.message import Request, Response
from shardnet.http.router import Router
from shardnet.http.websocket import WebSocket, websocket_route

from ..http.helpers import open_client
from .helpers import (
    TIMEOUT,
    RawUpstream,
    client,
    read_head,
    running_gateway,
    upstream_server,
    upstream_toml,
    wait_for,
)

ROUTE = '[[routes]]\nname = "ws"\nupstream = "u"\ntunnel_idle_timeout = "{idle}"\n'


def ws_app() -> Router:
    router = Router()

    @router.get("/echo")
    @websocket_route(subprotocols=["chat.v1"])
    async def echo(ws: WebSocket, request: Request) -> None:
        async for message in ws:
            await ws.send(message)

    @router.get("/plain")
    async def plain(request: Request) -> Response:
        return Response(b"not a websocket")

    return router


def config(port: int, idle: str = "5s") -> str:
    return upstream_toml("u", port) + ROUTE.format(idle=idle)


async def test_websocket_messages_cross_the_gateway() -> None:
    async with upstream_server(ws_app()) as up, running_gateway(config(up.port)) as gw:
        ws = await connect_websocket(
            f"ws://127.0.0.1:{gw.port}/echo", subprotocols=["chat.v1"]
        )
        assert ws.subprotocol == "chat.v1"
        await ws.send("hello")
        assert await asyncio.wait_for(ws.recv(), TIMEOUT) == "hello"
        big = bytes(range(256)) * 2048
        await ws.send(big)
        assert await asyncio.wait_for(ws.recv(), TIMEOUT) == big
        assert gw.metrics.active_tunnels.value == 1
        await ws.close()
        await wait_for(lambda: gw.metrics.active_tunnels.value == 0)
        ep = gw.state.upstreams["u"].endpoints[0]
        await wait_for(lambda: ep.inflight == 0)
        text = gw.metrics.render()
    assert (
        'gateway_requests_total{route="ws",status_class="1xx",upstream="u"} 1' in text
    )


async def test_refused_upgrade_is_proxied_as_a_normal_response() -> None:
    async with (
        upstream_server(ws_app()) as up,
        running_gateway(config(up.port)) as gw,
        open_client(gw.port) as raw,
    ):
        response = await raw.request(
            b"GET /plain HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\n"
            b"Upgrade: websocket\r\n\r\n"
        )
        assert response.status == 200
        assert response.body == b"not a websocket"
        assert response.header("upgrade") is None


async def test_raw_protocol_bytes_and_half_close() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        head = await read_head(reader)
        assert b"connection: upgrade" in head.lower()
        assert b"upgrade: x-raw" in head.lower()
        writer.write(
            b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n"
            b"Upgrade: x-raw\r\n\r\nbanner;"
        )
        data = await reader.read()  # until the client half-closes
        writer.write(data[::-1])
        await writer.drain()
        writer.write_eof()

    async with (
        RawUpstream(script) as up,
        running_gateway(config(up.port)) as gw,
        open_client(gw.port) as raw,
    ):
        await raw.send(
            b"GET /tunnel HTTP/1.1\r\nHost: h\r\n"
            b"Connection: Upgrade\r\nUpgrade: x-raw\r\n\r\n"
        )
        head = await asyncio.wait_for(raw.reader.readuntil(b"\r\n\r\n"), TIMEOUT)
        assert head.startswith(b"HTTP/1.1 101 ")
        assert b"Upgrade: x-raw" in head
        assert b"Via: 1.1 shardnet-gateway" in head
        assert await asyncio.wait_for(raw.reader.readexactly(7), TIMEOUT) == b"banner;"
        raw.writer.write(b"abc123")
        raw.writer.write_eof()
        rest = await asyncio.wait_for(raw.reader.read(), TIMEOUT)
        assert rest == b"321cba"


async def test_idle_tunnels_are_closed() -> None:
    async with (
        upstream_server(ws_app()) as up,
        running_gateway(config(up.port, idle="100ms")) as gw,
    ):
        ws = await connect_websocket(f"ws://127.0.0.1:{gw.port}/echo")
        await asyncio.wait_for(ws.closed, TIMEOUT)
        await wait_for(lambda: gw.metrics.active_tunnels.value == 0)


async def test_upstream_going_away_closes_the_client() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(
            b"HTTP/1.1 101 Switching Protocols\r\n"
            b"Connection: Upgrade\r\nUpgrade: x\r\n\r\n"
        )
        await writer.drain()

    async with (
        RawUpstream(script) as up,
        running_gateway(config(up.port)) as gw,
        open_client(gw.port) as raw,
    ):
        await raw.send(
            b"GET / HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: x\r\n\r\n"
        )
        data = await asyncio.wait_for(raw.reader.read(), TIMEOUT)
        assert data.startswith(b"HTTP/1.1 101 ")


async def test_server_shutdown_ends_tunnels() -> None:
    async with upstream_server(ws_app()) as up:
        async with running_gateway(config(up.port)) as gw:
            ws = await connect_websocket(f"ws://127.0.0.1:{gw.port}/echo")
            await ws.send("x")
            assert await asyncio.wait_for(ws.recv(), TIMEOUT) == "x"
        await asyncio.wait_for(ws.closed, TIMEOUT)


async def test_upgrade_with_a_body_is_forwarded_without_upgrading() -> None:
    async def show(request: Request) -> Response:
        body = await request.read()
        return Response(f"{request.headers.get('upgrade')} {body.decode()}".encode())

    async with (
        upstream_server(show) as up,
        running_gateway(config(up.port)) as gw,
        client() as http,
    ):
        response = await http.post(
            gw.url("/"), body=b"data", headers={"Connection": "upgrade", "Upgrade": "x"}
        )
        assert await response.read() == b"None data"
