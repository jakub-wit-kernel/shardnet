# SPDX-License-Identifier: Apache-2.0
"""Graceful stop: stop accepting, flush, close, force at the deadline."""

from __future__ import annotations

import asyncio
import contextlib
import io
import time

import pytest

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection
from shardnet.runtime.worker import Worker

from .fakes import RecordingHandler
from .netutil import HOST, SmallSendBuffer, connect, eventually, read_until_eof


async def started(**cfg: object) -> Worker:
    handler = SmallSendBuffer()
    w = Worker(0, handler, RuntimeConfig(host=HOST, **cfg))  # type: ignore[arg-type]
    await w.start()
    return w


async def test_idle_connections_make_stop_return_at_once() -> None:
    w = await started()
    clients = [await connect(w.tcp_port) for _ in range(6)]
    await eventually(lambda: w.stats().active == 6, what="accepts")
    began = time.monotonic()
    await w.stop(5.0)
    assert time.monotonic() - began < 1.0
    for reader, writer in clients:
        assert await read_until_eof(reader) == b""
        writer.close()
    st = w.stats()
    assert st.closed == 6
    assert st.active == 0


class Blaster(SmallSendBuffer):
    """Answers each byte with 1 MiB, so output queues without unread input.

    (Closing a socket with unread input makes the kernel send a reset,
    which would destroy the output the test wants to see.)
    """

    PAYLOAD = bytes(range(256)) * 4096

    def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
        for _ in range(len(data)):
            conn.send(self.PAYLOAD)
        return len(data)


async def test_queued_output_is_flushed_during_the_drain() -> None:
    w = Worker(0, Blaster(), RuntimeConfig(host=HOST))
    await w.start()
    reader, writer = await connect(w.tcp_port, rcvbuf=4096)
    writer.write(b"!")
    await eventually(lambda: w.stats().pending_out > 0, what="queued output")
    stopping = asyncio.create_task(w.stop(10.0))
    received = await read_until_eof(reader, within=10)
    await stopping
    assert received == Blaster.PAYLOAD
    assert w.stats().bytes_out == len(Blaster.PAYLOAD)
    writer.close()


async def test_peer_that_never_reads_is_forced_closed_at_the_deadline(
    log_stream: io.StringIO,
) -> None:
    w = await started(max_pending_out=32 * 1024)
    _, writer = await connect(w.tcp_port, rcvbuf=4096)
    writer.write(b"s" * (1 << 20))
    await eventually(lambda: w.stats().read_pauses >= 1, what="backpressure")
    began = time.monotonic()
    await w.stop(0.2)
    elapsed = time.monotonic() - began
    assert 0.15 <= elapsed < 2.0
    assert w.stats().active == 0
    assert "forcing 1 connections closed" in log_stream.getvalue()
    writer.close()
    with contextlib.suppress(ConnectionError):
        await writer.wait_closed()


async def test_no_new_connections_while_draining() -> None:
    w = await started(max_pending_out=32 * 1024)
    reader, writer = await connect(w.tcp_port, rcvbuf=4096)
    writer.write(b"s" * (1 << 20))
    await eventually(lambda: w.stats().read_pauses >= 1, what="backpressure")
    stopping = asyncio.create_task(w.stop(1.0))
    await eventually(lambda: w.shard.draining, what="drain start")
    with pytest.raises(ConnectionRefusedError):
        await connect(w.tcp_port)
    reader.feed_eof()
    writer.close()
    await stopping


async def test_stop_is_idempotent_and_shared() -> None:
    w = await started()
    _, writer = await connect(w.tcp_port)
    await eventually(lambda: w.stats().active == 1)
    await asyncio.gather(w.stop(1.0), w.stop(1.0))
    await w.stop(1.0)
    assert w.stats().closed == 1
    writer.close()


async def test_stop_closes_the_udp_socket() -> None:
    w = await started(udp_port=0)
    assert w.udp is not None
    await w.stop(0.5)
    assert w.udp is None


async def test_handlers_see_on_close_for_every_drained_connection() -> None:
    h = RecordingHandler()
    w = Worker(0, h, RuntimeConfig(host=HOST))
    await w.start()
    clients = [await connect(w.tcp_port) for _ in range(4)]
    await eventually(lambda: w.stats().active == 4)
    await w.stop(1.0)
    assert h.closes() == 4
    for _, writer in clients:
        writer.close()


class Goodbye(RecordingHandler):
    def on_shutdown(self, conn: Connection) -> None:
        conn.send(b"GOODBYE\n")
        conn.close()


async def test_on_shutdown_can_say_goodbye() -> None:
    w = Worker(0, Goodbye(), RuntimeConfig(host=HOST))
    await w.start()
    reader, writer = await connect(w.tcp_port)
    await eventually(lambda: w.stats().active == 1)
    await w.stop(2.0)
    assert await read_until_eof(reader) == b"GOODBYE\n"
    writer.close()


class Lingering(RecordingHandler):
    def on_shutdown(self, conn: Connection) -> None:
        conn.send(b"finishing up\n")


async def test_connections_left_open_by_on_shutdown_hit_the_deadline() -> None:
    h = Lingering()
    w = Worker(0, h, RuntimeConfig(host=HOST))
    await w.start()
    reader, writer = await connect(w.tcp_port)
    await eventually(lambda: w.stats().active == 1)
    began = time.monotonic()
    await w.stop(0.2)
    assert time.monotonic() - began >= 0.15
    assert await reader.readline() == b"finishing up\n"
    with contextlib.suppress(ConnectionResetError):
        assert await read_until_eof(reader) == b""
    assert h.closes() == 1
    writer.close()


async def test_failing_on_shutdown_aborts_the_connection(
    log_stream: io.StringIO,
) -> None:
    class Broken(RecordingHandler):
        def on_shutdown(self, conn: Connection) -> None:
            raise RuntimeError("cannot say goodbye")

    w = Worker(0, Broken(), RuntimeConfig(host=HOST))
    await w.start()
    reader, writer = await connect(w.tcp_port)
    await eventually(lambda: w.stats().active == 1)
    began = time.monotonic()
    await w.stop(5.0)
    assert time.monotonic() - began < 1.0
    assert "cannot say goodbye" in log_stream.getvalue()
    with contextlib.suppress(ConnectionResetError):
        await read_until_eof(reader)
    writer.close()
