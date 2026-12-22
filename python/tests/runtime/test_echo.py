# SPDX-License-Identifier: Apache-2.0
"""The echo handler end to end, on an in-process multi-worker server."""

from __future__ import annotations

import asyncio
import hashlib
import os
from collections.abc import AsyncIterator

import pytest

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection
from shardnet.runtime.echo import EchoHandler
from shardnet.runtime.server import Server

from .netutil import HOST, connect, echo_once, eventually, read_until_eof, udp_client


@pytest.fixture
async def server() -> AsyncIterator[Server]:
    srv = Server(EchoHandler(), RuntimeConfig(host=HOST, workers=2, udp_port=0))
    await srv.start()
    yield srv
    await srv.stop(1.0)


async def test_tcp_echo(server: Server) -> None:
    assert await echo_once(server.tcp_port, b"echo me") == b"echo me"


async def test_half_close_flushes_every_echoed_byte(server: Server) -> None:
    payload = os.urandom(3 << 20)
    reader, writer = await connect(server.tcp_port)

    async def send_then_half_close() -> None:
        writer.write(payload)
        await writer.drain()
        writer.write_eof()

    sender = asyncio.create_task(send_then_half_close())
    echoed = await read_until_eof(reader, within=20)
    await sender
    writer.close()
    assert len(echoed) == len(payload)
    assert hashlib.sha256(echoed).digest() == hashlib.sha256(payload).digest()


async def test_partial_writes_in_odd_sizes(server: Server) -> None:
    reader, writer = await connect(server.tcp_port)
    sent = bytearray()
    for size in (1, 7, 4096, 65535, 65536, 65537, 3, 200_000):
        chunk = os.urandom(size)
        sent += chunk
        writer.write(chunk)
    writer.write_eof()
    echoed = await read_until_eof(reader, within=10)
    writer.close()
    assert echoed == bytes(sent)


async def test_many_concurrent_echo_clients(server: Server) -> None:
    async def client(i: int) -> None:
        reader, writer = await connect(server.tcp_port)
        try:
            for round_ in range(5):
                msg = f"{i}:{round_};".encode() * (i % 7 + 1)
                writer.write(msg)
                assert await asyncio.wait_for(reader.readexactly(len(msg)), 5) == msg
        finally:
            writer.close()

    await asyncio.gather(*(client(i) for i in range(150)))
    await eventually(lambda: server.stats().closed == 150, what="closes")
    st = server.stats()
    assert st.bytes_in == st.bytes_out
    assert st.accepted == 150


async def test_udp_echo(server: Server) -> None:
    client = await udp_client(server.udp_port)
    try:
        client.send(b"datagram")
        assert await client.recv() == b"datagram"
    finally:
        client.close()


async def test_send_after_close_inside_on_data_ends_the_connection() -> None:
    handler = EchoHandler()
    seen: list[str] = []

    class Closer(EchoHandler):
        def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
            conn.close()
            seen.append("closed")
            return handler.on_data(conn, data)

    srv = Server(Closer(), RuntimeConfig(host=HOST))
    await srv.start()
    try:
        reader, writer = await connect(srv.tcp_port)
        writer.write(b"x")
        assert await read_until_eof(reader) == b""
        writer.close()
        await eventually(lambda: srv.stats().closed == 1)
        assert seen == ["closed"]
    finally:
        await srv.stop()


async def test_close_after_reply_delivers_the_reply() -> None:
    class Bye(EchoHandler):
        def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
            conn.send(b"BYE " + bytes(data))
            conn.close()
            return len(data)

    srv = Server(Bye(), RuntimeConfig(host=HOST))
    await srv.start()
    try:
        reader, writer = await connect(srv.tcp_port)
        writer.write(b"QUIT")
        assert await read_until_eof(reader) == b"BYE QUIT"
        writer.close()
    finally:
        await srv.stop()
