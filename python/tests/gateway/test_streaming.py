# SPDX-License-Identifier: Apache-2.0
"""Bodies stream through the gateway in both directions, never buffered.

Each test would deadlock or blow its memory bound if the gateway read a
whole body before forwarding it: the far side only produces more once
the near side has seen the first piece, and the large transfers are
measured with tracemalloc against a ceiling far below their size.
"""

from __future__ import annotations

import asyncio
import tracemalloc
from collections.abc import AsyncIterator

from shardnet.http.message import Request, Response

from .helpers import TIMEOUT, client, running_gateway, upstream_server, upstream_toml

CHUNK = b"x" * (64 * 1024)


def config(port: int) -> str:
    return (
        '[[listeners]]\naddress = "127.0.0.1:0"\n'
        + upstream_toml("u", port)
        + '[[routes]]\nname = "r"\nupstream = "u"\nmax_body = 0\n'
        + 'read_timeout = "5s"\n'
    )


async def test_request_body_reaches_upstream_before_upload_ends() -> None:
    first_seen = asyncio.Event()
    received: list[int] = []

    async def upstream(request: Request) -> Response:
        async for chunk in request.body:
            received.append(len(chunk))
            first_seen.set()
        return Response(str(sum(received)).encode())

    async def upload() -> AsyncIterator[bytes]:
        yield b"first"
        # Only continue once the upstream has the first piece: a gateway
        # that waited for the whole body would hang here.
        await asyncio.wait_for(first_seen.wait(), TIMEOUT)
        yield b"second"

    async with (
        upstream_server(upstream) as up,
        running_gateway(config(up.port)) as gw,
        client() as http,
    ):
        response = await http.post(gw.url("/upload"), body=upload())
        assert await response.read() == b"11"


async def test_response_body_reaches_client_before_upstream_finishes() -> None:
    first_read = asyncio.Event()

    async def produce() -> AsyncIterator[bytes]:
        yield b"first"
        await asyncio.wait_for(first_read.wait(), TIMEOUT)
        yield b"second"

    async def upstream(request: Request) -> Response:
        return Response.streaming(produce())

    async with (
        upstream_server(upstream) as up,
        running_gateway(config(up.port)) as gw,
        client() as http,
    ):
        response = await http.get(gw.url("/download"))
        assert response.headers.get("Transfer-Encoding") == "chunked"
        chunks = response.iter_raw()
        assert await anext(chunks) == b"first"
        first_read.set()
        assert b"".join([chunk async for chunk in chunks]) == b"second"


async def test_large_bodies_stream_both_ways_in_bounded_memory() -> None:
    size = 32 * 1024 * 1024
    count = size // len(CHUNK)

    async def produce() -> AsyncIterator[bytes]:
        for _ in range(count):
            yield CHUNK

    async def upstream(request: Request) -> Response:
        total = 0
        async for chunk in request.body:
            total += len(chunk)
        assert total == size
        return Response.streaming(produce(), headers=[("Content-Length", str(size))])

    async with (
        upstream_server(upstream) as up,
        running_gateway(config(up.port)) as gw,
        client() as http,
    ):
        tracemalloc.start()
        try:
            response = await http.put(gw.url("/big"), body=produce())
            assert response.headers.get("Content-Length") == str(size)
            received = 0
            async for chunk in response.iter_raw():
                received += len(chunk)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    assert received == size
    # 64 MiB went through; the gateway, upstream and client together
    # never held more than a few buffers of it.
    assert peak < 8 * 1024 * 1024, peak


async def test_slow_reader_pushes_back_on_the_upstream() -> None:
    produced = 0
    total = 256 * 1024 * 1024
    closed = asyncio.Event()

    async def produce() -> AsyncIterator[bytes]:
        nonlocal produced
        try:
            while produced < total:
                produced += len(CHUNK)
                yield CHUNK
        finally:
            closed.set()

    async def upstream(request: Request) -> Response:
        return Response.streaming(produce())

    async with (
        upstream_server(upstream) as up,
        running_gateway(config(up.port)) as gw,
        client() as http,
    ):
        response = await http.get(gw.url("/firehose"))
        assert response.status == 200
        # The client reads nothing more. Wait until the upstream has
        # stopped producing: socket buffers and the gateway's bounded
        # flow control fill up, then writes pause all the way back.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + TIMEOUT
        last = -1
        while produced != last:
            assert loop.time() < deadline, "upstream never paused"
            last = produced
            await asyncio.sleep(0.1)
        assert produced < total // 4, produced
        response.close()
        await asyncio.wait_for(closed.wait(), TIMEOUT)
    assert produced < total
