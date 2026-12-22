# SPDX-License-Identifier: Apache-2.0
"""Upstream connections: exchanges, keep-alive, failures and tunnels."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from shardnet.gateway.upstream import (
    ConnectError,
    UpstreamConnection,
    UpstreamProtocolError,
    UpstreamResetError,
)
from shardnet.http.message import Request, Response

from .helpers import (
    TIMEOUT,
    RawUpstream,
    closed_port,
    read_head,
    upstream_server,
    wait_for,
)


async def hello(request: Request) -> Response:
    body = await request.read()
    return Response(f"{request.method} {request.target} {len(body)}".encode())


async def exchange(
    conn: UpstreamConnection, raw: bytes, method: str = "GET"
) -> tuple[int, bytes, bool]:
    """Status, body and whether the connection stays reusable."""
    conn.begin(method)
    conn.write(raw)
    head = await asyncio.wait_for(conn.response_head(), TIMEOUT)
    body = await conn.body.read_all()
    return head.status, body, conn.finish()


async def test_request_and_keep_alive_reuse() -> None:
    async with upstream_server(hello) as server:
        conn = await UpstreamConnection.open(
            "127.0.0.1", server.port, connect_timeout=TIMEOUT
        )
        try:
            result = await exchange(conn, b"GET /a HTTP/1.1\r\nHost: x\r\n\r\n")
            assert result == (200, b"GET /a 0", True)
            _, body, _ = await exchange(
                conn,
                b"POST /b HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\nabc",
                "POST",
            )
            assert body == b"POST /b 3"
            assert conn.requests == 2
            assert len(server.connections) == 1
        finally:
            conn.close()


async def test_response_body_streams_in_pieces() -> None:
    release = asyncio.Event()

    async def chunks() -> Any:
        yield b"first"
        await release.wait()
        yield b"second"

    async def handler(request: Request) -> Response:
        return Response.streaming(chunks())

    async with upstream_server(handler) as server:
        conn = await UpstreamConnection.open(
            "127.0.0.1", server.port, connect_timeout=TIMEOUT
        )
        conn.begin("GET")
        conn.write(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        head = await asyncio.wait_for(conn.response_head(), TIMEOUT)
        assert head.chunked
        assert await asyncio.wait_for(conn.body.read(), TIMEOUT) == b"first"
        release.set()
        assert await asyncio.wait_for(conn.body.read_all(), TIMEOUT) == b"second"
        assert conn.reusable
        conn.close()


async def test_refused_connection() -> None:
    with pytest.raises(ConnectError, match="failed") as info:
        await UpstreamConnection.open(
            "127.0.0.1", closed_port(), connect_timeout=TIMEOUT
        )
    assert not info.value.timed_out


async def test_connect_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = asyncio.get_running_loop()

    async def never(*args: object, **kwargs: object) -> Any:
        await asyncio.Event().wait()

    monkeypatch.setattr(loop, "create_connection", never)
    with pytest.raises(ConnectError, match="timed out") as info:
        await UpstreamConnection.open("192.0.2.1", 80, connect_timeout=0.01)
    assert info.value.timed_out


async def test_close_before_response_is_a_reset() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)

    async with RawUpstream(script) as raw:
        conn = await UpstreamConnection.open(
            "127.0.0.1", raw.port, connect_timeout=TIMEOUT
        )
        with pytest.raises(UpstreamResetError):
            await exchange(conn, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        await asyncio.wait_for(conn.closed, TIMEOUT)
        with pytest.raises(UpstreamResetError, match="closed"):
            conn.begin("GET")


async def test_invalid_response_is_a_protocol_error() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n"
        )
        await reader.read()

    async with RawUpstream(script) as raw:
        conn = await UpstreamConnection.open(
            "127.0.0.1", raw.port, connect_timeout=TIMEOUT
        )
        with pytest.raises(UpstreamProtocolError, match="Content-Length"):
            await exchange(conn, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        await asyncio.wait_for(conn.closed, TIMEOUT)


async def test_truncated_body_fails_the_stream() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort")
        await writer.drain()

    async with RawUpstream(script) as raw:
        conn = await UpstreamConnection.open(
            "127.0.0.1", raw.port, connect_timeout=TIMEOUT
        )
        conn.begin("GET")
        conn.write(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        await asyncio.wait_for(conn.response_head(), TIMEOUT)
        with pytest.raises(UpstreamResetError):
            await asyncio.wait_for(conn.body.read_all(), TIMEOUT)
        assert not conn.reusable


async def test_connection_close_is_not_reusable() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(
            b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok"
        )
        await writer.drain()

    async with RawUpstream(script) as raw:
        conn = await UpstreamConnection.open(
            "127.0.0.1", raw.port, connect_timeout=TIMEOUT
        )
        result = await exchange(conn, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        assert result == (200, b"ok", False)
        await asyncio.wait_for(conn.closed, TIMEOUT)


async def test_body_until_close() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(b"HTTP/1.1 200 OK\r\n\r\nall of it")
        await writer.drain()

    async with RawUpstream(script) as raw:
        conn = await UpstreamConnection.open(
            "127.0.0.1", raw.port, connect_timeout=TIMEOUT
        )
        result = await exchange(conn, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        assert result == (200, b"all of it", False)


async def test_interim_responses_are_skipped() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(
            b"HTTP/1.1 100 Continue\r\n\r\n"
            b"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n"
        )
        writer.write(b"HTTP/1.1 204 No Content\r\n\r\n")
        await reader.read()

    async with RawUpstream(script) as raw:
        conn = await UpstreamConnection.open(
            "127.0.0.1", raw.port, connect_timeout=TIMEOUT
        )
        result = await exchange(conn, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        assert result == (204, b"", True)
        conn.close()


async def test_stray_bytes_on_an_idle_connection_close_it() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        await asyncio.sleep(0.05)
        writer.write(b"HTTP/1.1 200 OK\r\n")
        await reader.read()

    async with RawUpstream(script) as raw:
        conn = await UpstreamConnection.open(
            "127.0.0.1", raw.port, connect_timeout=TIMEOUT
        )
        assert (await exchange(conn, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"))[2]
        await asyncio.wait_for(conn.closed, TIMEOUT)
        assert not conn.reusable


async def test_switching_protocols_hands_over_raw_bytes() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(
            b"HTTP/1.1 101 Switching Protocols\r\n"
            b"Upgrade: x\r\nConnection: upgrade\r\n\r\nearly"
        )
        await writer.drain()
        data = await reader.readexactly(4)
        writer.write(data.upper())
        await writer.drain()

    async with RawUpstream(script) as raw:
        conn = await UpstreamConnection.open(
            "127.0.0.1", raw.port, connect_timeout=TIMEOUT
        )
        conn.begin("GET")
        conn.write(
            b"GET / HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: x\r\n\r\n"
        )
        head = await asyncio.wait_for(conn.response_head(), TIMEOUT)
        assert head.status == 101
        assert conn.switched
        received = bytearray()
        eof = asyncio.Event()
        leftover = conn.start_tunnel(received.extend, eof.set)
        received[:0] = leftover
        conn.write(b"ping")
        await wait_for(lambda: bytes(received).endswith(b"PING"))
        assert bytes(received).startswith(b"early")
        await asyncio.wait_for(eof.wait(), TIMEOUT)
        assert not conn.reusable
        conn.close()
        await asyncio.wait_for(conn.closed, TIMEOUT)


async def test_tunnel_needs_a_switch() -> None:
    async with upstream_server(hello) as server:
        conn = await UpstreamConnection.open(
            "127.0.0.1", server.port, connect_timeout=TIMEOUT
        )
        await exchange(conn, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        with pytest.raises(RuntimeError, match="did not switch"):
            conn.start_tunnel(lambda data: None, lambda: None)
        conn.close()
