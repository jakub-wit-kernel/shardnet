# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import time
from collections.abc import Callable

import pytest

from shardnet.bench.conn import Conn, StreamConn, open_stream
from shardnet.bench.stats import Recorder
from shardnet.bench.wire.base import Codec
from shardnet.bench.wire.echo import EchoCodec
from shardnet.bench.wire.http import HttpCodec

from . import servers


class Listener:
    def __init__(self) -> None:
        self.freed = 0
        self.closed: list[Conn] = []
        self.changed = asyncio.Event()

    def on_capacity(self, conn: Conn, freed: int) -> None:
        self.freed += freed
        self.changed.set()

    def on_closed(self, conn: Conn) -> None:
        self.closed.append(conn)
        self.changed.set()

    async def wait_for(self, predicate: Callable[[], object]) -> None:
        async with asyncio.timeout(5):
            while not predicate():
                self.changed.clear()
                await self.changed.wait()


def measuring_recorder() -> Recorder:
    rec = Recorder()
    rec.start_measuring()
    return rec


async def connect(
    port: int,
    codec: Codec,
    rec: Recorder,
    listener: Listener,
    request_timeout: float = 5.0,
) -> StreamConn:
    return await open_stream(
        "127.0.0.1",
        port,
        codec,
        rec,
        listener,
        request_timeout=request_timeout,
        connect_timeout=2.0,
    )


async def test_pipelined_echo_records_every_reply() -> None:
    rec, listener = measuring_recorder(), Listener()
    async with servers.Server(servers.echo) as srv:
        conn = await connect(srv.port, EchoCodec(100), rec, listener)
        conn.send(0, count=8)
        assert conn.pending == 8
        await listener.wait_for(lambda: listener.freed == 8)
        assert conn.pending == 0
        conn.close()
        await listener.wait_for(lambda: listener.closed)
    assert rec.requests == 8
    assert rec.bytes == 800
    assert rec.codes == {"ok": 8}
    assert sum(rec.errors.values()) == 0  # closing on purpose is no error


async def test_latency_is_measured_from_the_intended_time() -> None:
    rec, listener = measuring_recorder(), Listener()
    async with servers.Server(servers.echo) as srv:
        conn = await connect(srv.port, EchoCodec(8), rec, listener)
        long_ago = rec.measure_start_ns - 2_000_000_000
        conn.send(long_ago)
        await listener.wait_for(lambda: listener.freed == 1)
        conn.close()
        await listener.wait_for(lambda: listener.closed)
    assert rec.hist.min is not None
    assert rec.hist.min >= 2_000_000_000


async def test_server_closing_mid_request_is_a_closed_error() -> None:
    rec, listener = measuring_recorder(), Listener()
    async with servers.Server(servers.echo_then_close(150)) as srv:
        conn = await connect(srv.port, EchoCodec(100), rec, listener)
        conn.send(0, count=2)
        await listener.wait_for(lambda: listener.closed)
    assert not conn.alive
    assert rec.requests == 1
    assert rec.errors["closed"] == 1


async def test_silent_server_times_out() -> None:
    rec, listener = measuring_recorder(), Listener()
    async with servers.Server(servers.silent) as srv:
        conn = await connect(
            srv.port, EchoCodec(8), rec, listener, request_timeout=0.05
        )
        conn.send(0)
        conn.expire(rec.measure_start_ns)  # too early: nothing happens
        assert conn.alive
        conn.expire(time.monotonic_ns() + 60_000_000)
        await listener.wait_for(lambda: listener.closed)
    assert rec.errors["timeout"] == 1
    assert rec.errors["closed"] == 0


async def test_malformed_reply_is_a_protocol_error() -> None:
    rec, listener = measuring_recorder(), Listener()
    async with servers.Server(servers.reply_with(b"NOT HTTP\r\n\r\n")) as srv:
        conn = await connect(srv.port, HttpCodec("127.0.0.1", srv.port), rec, listener)
        conn.send(0)
        await listener.wait_for(lambda: listener.closed)
    assert rec.errors["protocol"] == 1
    assert rec.requests == 0


async def test_unsolicited_reply_is_a_protocol_error() -> None:
    rec, listener = measuring_recorder(), Listener()
    async with servers.Server(servers.reply_with(b"r" * 16)) as srv:
        conn = await connect(srv.port, EchoCodec(8), rec, listener)
        conn.send(0)
        await listener.wait_for(lambda: listener.closed)
    assert rec.errors["protocol"] == 1


async def test_connection_close_from_http_server_drains_then_closes() -> None:
    rec, listener = measuring_recorder(), Listener()
    handler = servers.http_responder(close_every=1)
    async with servers.Server(handler) as srv:
        conn = await connect(srv.port, HttpCodec("127.0.0.1", srv.port), rec, listener)
        conn.send(0)
        await listener.wait_for(lambda: listener.closed)
    assert rec.requests == 1
    assert rec.codes == {"200": 1}
    assert sum(rec.errors.values()) == 0
    assert listener.freed == 0  # a closing connection offers no capacity


async def test_send_on_a_closed_connection_is_ignored() -> None:
    rec, listener = measuring_recorder(), Listener()
    async with servers.Server(servers.echo) as srv:
        conn = await connect(srv.port, EchoCodec(8), rec, listener)
        conn.close()
        conn.send(0)
        assert conn.pending == 0
        await listener.wait_for(lambda: listener.closed)


async def test_refused_connection_raises() -> None:
    async with servers.Server(servers.echo) as srv:
        port = srv.port
    with pytest.raises(ConnectionRefusedError):
        await connect(port, EchoCodec(8), measuring_recorder(), Listener())
