# SPDX-License-Identifier: Apache-2.0
"""Idle, header, body and write timeouts (slowloris and slow readers)."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncIterator

from shardnet.http.httpd import ServerConfig
from shardnet.http.message import Request, Response

from .helpers import get, open_client, running_server, serve, wait_for

FAST = ServerConfig(
    idle_timeout=0.2, header_timeout=0.3, body_timeout=0.3, write_timeout=0.3
)


async def test_idle_connection_is_closed_silently() -> None:
    async with serve(config=FAST) as (_server, client):
        assert await client.read_eof() == b""


async def test_idle_after_a_request_is_closed() -> None:
    async with serve(config=FAST) as (_server, client):
        r = await client.request(get())
        assert r.status == 200
        assert await client.read_eof() == b""


async def test_trickled_head_times_out_with_408() -> None:
    async with serve(config=FAST) as (_server, client):
        head = get()
        closed = asyncio.create_task(client.read_eof())
        for i in range(len(head) - 2):
            if closed.done():
                break
            # Each byte arrives well inside the idle timeout; only the fixed
            # header budget can end this.
            await client.send(head[i : i + 1])
            await asyncio.sleep(0.02)
        data = await closed
        assert data.startswith(b"HTTP/1.1 408 ")
        assert b"Connection: close" in data


async def test_stalled_body_times_out_with_408() -> None:
    async with serve(config=FAST) as (_server, client):
        r = await client.request(
            b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 10\r\n\r\nab"
        )
        assert r.status == 408
        assert r.header("connection") == "close"
        assert await client.read_eof() == b""


async def test_backpressure_does_not_count_as_a_stall() -> None:
    async def handler(request: Request) -> Response:
        # Read nothing until well past body_timeout: the socket is paused
        # because of us, so the client must not be blamed.
        await asyncio.sleep(FAST.body_timeout * 2)
        return Response(str(len(await request.read())))

    config = ServerConfig(body_timeout=FAST.body_timeout, body_buffer=1024)
    async with serve(handler, config) as (_server, client):
        body = b"x" * 200_000
        head = b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: %d\r\n\r\n" % len(body)
        r = await client.request(head + body)
        assert (r.status, r.body) == (200, b"200000")


async def test_client_that_stops_reading_is_dropped() -> None:
    async def handler(request: Request) -> Response:
        async def endless() -> AsyncIterator[bytes]:
            chunk = b"z" * 1024 * 1024
            while True:
                yield chunk

        return Response.streaming(endless())

    async with (
        running_server(handler, FAST) as server,
        open_client(server.port) as client,
    ):
        sock = client.writer.get_extra_info("socket")
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        await client.send(get())
        await wait_for(lambda: len(server.connections) == 1)
        await wait_for(lambda: not server.connections)


async def test_fresh_connection_gets_idle_timeout_too() -> None:
    config = ServerConfig(idle_timeout=0.1, header_timeout=10)
    async with running_server(config=config) as server:
        reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
        assert await asyncio.wait_for(reader.read(), 5) == b""
        writer.close()
        await writer.wait_closed()
