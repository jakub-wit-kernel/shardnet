# SPDX-License-Identifier: Apache-2.0
"""Graceful drain: in-flight requests finish, idle connections close."""

from __future__ import annotations

import asyncio

from shardnet.http.httpd import HttpServer
from shardnet.http.message import Request, Response

from .helpers import RawClient, get


async def test_drain_finishes_in_flight_and_closes_idle() -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def handler(request: Request) -> Response:
        if request.path == "/slow":
            entered.set()
            await release.wait()
        return Response(b"done " + request.path.encode())

    server = HttpServer(handler)
    await server.start()
    port = server.port
    busy = await RawClient.connect(port)
    idle = await RawClient.connect(port)
    try:
        assert (await idle.request(get("/warm"))).status == 200
        await busy.send(get("/slow"))
        await entered.wait()
        stopping = asyncio.create_task(server.stop(drain=5.0))
        # The idle keep-alive connection is closed at once.
        assert await idle.read_eof() == b""
        assert server.draining
        release.set()
        r = await busy.response()
        assert r.body == b"done /slow"
        assert r.header("connection") == "close"
        assert await busy.read_eof() == b""
        await stopping
        assert not server.connections
    finally:
        await busy.close()
        await idle.close()


async def test_drain_timeout_cancels_stuck_handlers() -> None:
    entered = asyncio.Event()
    cancelled = asyncio.Event()

    async def handler(request: Request) -> Response:
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        return Response(b"")

    server = HttpServer(handler)
    await server.start()
    client = await RawClient.connect(server.port)
    try:
        await client.send(get())
        await entered.wait()
        await server.stop(drain=0.1)
        assert cancelled.is_set()
        assert await client.read_eof() == b""
    finally:
        await client.close()


async def test_listener_closes_on_stop() -> None:
    server = HttpServer(lambda r: _ok())
    await server.start()
    port = server.port
    await server.stop()
    try:
        _, writer = await asyncio.open_connection("127.0.0.1", port)
    except OSError:
        return
    writer.close()
    raise AssertionError("connection accepted after stop()")


async def test_stop_twice_is_harmless() -> None:
    server = HttpServer(lambda r: _ok())
    await server.start()
    await server.stop()
    await server.stop()


async def _ok() -> Response:
    return Response(b"ok")
