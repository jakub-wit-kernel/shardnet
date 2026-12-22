# SPDX-License-Identifier: Apache-2.0
"""The WebSocket client against the package's own server."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from shardnet.http.agent import connect_websocket
from shardnet.http.httpd import HttpServer
from shardnet.http.message import Request, Response
from shardnet.http.router import Router
from shardnet.http.websocket import ConnectionClosedError, WebSocket, websocket_route

from .helpers import running_server


def make_app() -> Router:
    router = Router()

    @router.get("/echo")
    @websocket_route(subprotocols=["echo.v1"], max_message=4096)
    async def echo(ws: WebSocket, request: Request) -> None:
        async for message in ws:
            await ws.send(message)

    @router.get("/greet")
    @websocket_route()
    async def greet(ws: WebSocket, request: Request) -> None:
        await ws.send(f"hello {request.query.get('name', 'nobody')}")
        await ws.close(4001, "that is all")

    @router.get("/plain")
    async def plain(request: Request) -> Response:
        return Response(b"not a websocket")

    return router


@pytest.fixture
async def server() -> AsyncIterator[HttpServer]:
    async with running_server(make_app()) as srv:
        yield srv


def ws_url(server: HttpServer, path: str) -> str:
    return f"ws://127.0.0.1:{server.port}{path}"


async def test_echo_round_trip(server: HttpServer) -> None:
    ws = await connect_websocket(ws_url(server, "/echo"), subprotocols=["echo.v1"])
    assert ws.subprotocol == "echo.v1"
    await ws.send("text ☃")
    assert await ws.recv() == "text ☃"
    await ws.send(b"\x00\x01" * 1500, fragment_size=1000)
    assert await ws.recv() == b"\x00\x01" * 1500
    await ws.ping(b"are you there")
    await ws.close()
    assert ws.close_code == 1000
    assert ws.closed.done()


async def test_application_close_code_reaches_the_client(
    server: HttpServer,
) -> None:
    ws = await connect_websocket(ws_url(server, "/greet?name=ann"))
    assert await ws.recv() == "hello ann"
    with pytest.raises(ConnectionClosedError) as first:
        await anext(aiter(ws))
    assert first.value.code == 4001
    assert (ws.close_code, ws.close_reason) == (4001, "that is all")
    with pytest.raises(ConnectionClosedError) as info:
        await ws.recv()
    assert not info.value.ok
    with pytest.raises(ConnectionClosedError):
        await ws.send("too late")


async def test_oversized_message_closes_with_1009(server: HttpServer) -> None:
    ws = await connect_websocket(ws_url(server, "/echo"))
    await ws.send(b"x" * 5000)
    with pytest.raises(ConnectionClosedError) as info:
        await ws.recv()
    assert info.value.code == 1009


async def test_refused_upgrade_raises(server: HttpServer) -> None:
    with pytest.raises(ConnectionError, match="status 200"):
        await connect_websocket(ws_url(server, "/plain"))
    with pytest.raises(ConnectionError, match="status 404"):
        await connect_websocket(ws_url(server, "/missing"))


async def test_http_url_and_extra_headers(server: HttpServer) -> None:
    url = f"http://127.0.0.1:{server.port}/echo"
    ws = await connect_websocket(url, headers={"X-Trace": "1"}, origin="http://o")
    await ws.send("hi")
    assert await ws.recv() == "hi"
    await ws.close()


async def test_many_messages_with_backpressure(server: HttpServer) -> None:
    ws = await connect_websocket(ws_url(server, "/echo"))
    count = 200

    async def send_all() -> None:
        for i in range(count):
            await ws.send(f"m{i}")

    sender = asyncio.create_task(send_all())
    received = [await ws.recv() for _ in range(count)]
    await sender
    assert received == [f"m{i}" for i in range(count)]
    await ws.close()


async def test_normal_close_ends_iteration_quietly(server: HttpServer) -> None:
    ws = await connect_websocket(ws_url(server, "/echo"))
    await ws.send("last")
    assert await ws.recv() == "last"
    closing = asyncio.create_task(ws.close())
    assert [m async for m in ws] == []
    await closing
