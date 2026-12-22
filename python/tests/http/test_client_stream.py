# SPDX-License-Identifier: Apache-2.0
"""Client-side streaming, trailers, decompression and body timeouts."""

from __future__ import annotations

import asyncio
import gzip
import zlib
from collections.abc import AsyncIterator

import pytest

from shardnet.http.agent import ClientConfig, HttpClient
from shardnet.http.compress import ContentDecoder, compression
from shardnet.http.errors import HttpError
from shardnet.http.message import Request, Response
from shardnet.http.middleware import chain
from shardnet.http.router import Router

from .helpers import running_server

TEXT = b"all work and no play makes a dull boy\n" * 400


def make_app(gate: asyncio.Event) -> Router:
    router = Router()

    @router.get("/stream")
    async def stream(request: Request) -> Response:
        async def gen() -> AsyncIterator[bytes]:
            yield b"first;"
            await gate.wait()
            yield b"second"

        return Response.streaming(gen())

    @router.get("/text")
    async def text(request: Request) -> Response:
        return Response(TEXT, content_type="text/plain")

    @router.get("/raw-gzip")
    async def raw_gzip(request: Request) -> Response:
        body = request.query.get("body", "")
        data = gzip.compress(body.encode()) if body else b"\x1f\x8bjunk"
        return Response(data, headers=[("Content-Encoding", "gzip")])

    @router.get("/stall")
    async def stall(request: Request) -> Response:
        async def gen() -> AsyncIterator[bytes]:
            yield b"partial"
            await gate.wait()

        return Response.streaming(gen())

    return router


@pytest.fixture
async def site() -> AsyncIterator[tuple[str, asyncio.Event]]:
    gate = asyncio.Event()
    app = chain(make_app(gate), compression())
    async with running_server(app) as server:
        yield f"http://127.0.0.1:{server.port}", gate
        gate.set()


async def test_chunks_arrive_before_the_stream_ends(
    site: tuple[str, asyncio.Event],
) -> None:
    base, gate = site
    async with HttpClient() as client:
        response = await client.get(base + "/stream")
        assert response.headers["transfer-encoding"] == "chunked"
        chunks = response.iter_bytes()
        assert await anext(chunks) == b"first;"
        gate.set()
        assert [c async for c in chunks] == [b"second"]
        assert client.idle_connections(base) == 1


async def test_gzip_is_decoded_transparently(site: tuple[str, asyncio.Event]) -> None:
    base, _ = site
    async with HttpClient() as client:
        response = await client.get(base + "/text")
        assert response.headers["content-encoding"] == "gzip"
        assert await response.read() == TEXT


async def test_raw_bytes_without_decompression(site: tuple[str, asyncio.Event]) -> None:
    base, _ = site
    async with HttpClient(ClientConfig(decompress=False)) as client:
        response = await client.get(base + "/text")
        assert "content-encoding" not in response.headers
        assert await response.read() == TEXT


async def test_corrupt_gzip_is_502(site: tuple[str, asyncio.Event]) -> None:
    base, _ = site
    async with HttpClient() as client:
        response = await client.get(base + "/raw-gzip")
        with pytest.raises(HttpError) as info:
            await response.read()
        assert info.value.status == 502


async def test_decompression_bomb_is_stopped(site: tuple[str, asyncio.Event]) -> None:
    base, _ = site
    async with HttpClient(ClientConfig(max_body=1000)) as client:
        response = await client.get(base + "/raw-gzip", params={"body": "z" * 5000})
        with pytest.raises(HttpError, match="limit"):
            await response.read()


async def test_body_read_timeout(site: tuple[str, asyncio.Event]) -> None:
    base, _ = site
    async with HttpClient(ClientConfig(read_timeout=0.2)) as client:
        response = await client.get(base + "/stall")
        with pytest.raises(TimeoutError, match="body"):
            await response.read()
        assert client.idle_connections(base) == 0


async def test_response_trailers() -> None:
    async def trailer_server(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"2\r\nhi\r\n0\r\nX-Checksum: 42\r\n\r\n"
        )
        await writer.drain()
        writer.close()

    srv = await asyncio.start_server(trailer_server, "127.0.0.1", 0)
    port = srv.sockets[0].getsockname()[1]
    try:
        async with HttpClient() as client:
            response = await client.get(f"http://127.0.0.1:{port}/")
            assert await response.read() == b"hi"
            assert response.trailers["x-checksum"] == "42"
    finally:
        srv.close()
        await srv.wait_closed()


def test_content_decoder_round_trips() -> None:
    data = b"hello " * 1000
    for coding, packed in (
        ("gzip", gzip.compress(data)),
        ("deflate", zlib.compress(data)),
    ):
        decoder = ContentDecoder(coding, len(data))
        out = b"".join(
            decoder.decode(packed[i : i + 7]) for i in range(0, len(packed), 7)
        )
        assert out + decoder.flush() == data


def test_content_decoder_errors() -> None:
    with pytest.raises(ValueError, match="unsupported"):
        ContentDecoder("br", 10)
    decoder = ContentDecoder("gzip", 100)
    decoder.decode(gzip.compress(b"x" * 50)[:10])
    with pytest.raises(ValueError, match="truncated"):
        decoder.flush()
