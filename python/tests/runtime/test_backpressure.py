# SPDX-License-Identifier: Apache-2.0
"""Output backpressure: reads pause at the high-water mark, resume at half."""

from __future__ import annotations

import asyncio
import io
import os

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection, State
from shardnet.runtime.shard import Shard

from .fakes import FakeTransport, RecordingHandler
from .netutil import (
    SmallSendBuffer,
    connect,
    eventually,
    read_until_eof,
    running_worker,
)


def make(limit: int) -> tuple[Shard, Connection, FakeTransport]:
    shard = Shard(0, RecordingHandler(), RuntimeConfig(max_pending_out=limit))
    conn = Connection(shard)
    t = FakeTransport(conn)
    conn.connection_made(t)
    return shard, conn, t


def test_limits_are_installed_on_the_transport() -> None:
    _, _, t = make(1000)
    assert t.get_write_buffer_limits() == (500, 1000)


def test_reading_pauses_above_the_limit_and_resumes_at_half() -> None:
    shard, conn, t = make(100)
    t.kernel_room = 0
    t.feed(b"x" * 60)
    assert t.reading
    t.feed(b"x" * 60)
    assert conn.read_paused
    assert not t.reading
    assert shard.snapshot().read_pauses == 1
    t.drain(60)
    assert conn.read_paused
    t.drain(10)
    assert not conn.read_paused
    assert t.reading
    t.drain()
    assert bytes(t.sent) == b"x" * 120


def test_pending_output_is_bounded_by_limit_plus_one_read() -> None:
    limit, chunk = 1000, 256
    shard = Shard(
        0, RecordingHandler(), RuntimeConfig(max_pending_out=limit, read_chunk=chunk)
    )
    conn = Connection(shard)
    t = FakeTransport(conn)
    conn.connection_made(t)
    t.kernel_room = 0
    pushed = 0
    peak = 0
    while t.reading:
        t.feed(b"y" * chunk)
        pushed += chunk
        peak = max(peak, shard.snapshot().pending_out)
    assert pushed > limit
    assert peak <= limit + chunk
    assert shard.snapshot().read_pauses == 1


def test_pause_and_resume_count_once_per_episode() -> None:
    shard, conn, t = make(10)
    t.kernel_room = 0
    for _ in range(3):
        t.feed(b"z" * 20)
        assert not t.reading
        t.drain()
        assert t.reading
    assert shard.snapshot().read_pauses == 3
    conn.pause_writing()
    conn.pause_writing()
    assert shard.snapshot().read_pauses == 4


def test_resume_does_not_restart_reading_on_a_closing_connection() -> None:
    _, conn, t = make(10)
    t.kernel_room = 0
    t.feed(b"z" * 20)
    conn.close()
    assert conn.state is State.CLOSING
    t.drain(15)
    assert not conn.read_paused
    assert not t.reading
    t.drain()
    assert conn.state is State.DEAD


async def test_peer_that_does_not_read_cannot_grow_server_memory() -> None:
    limit, chunk = 64 * 1024, 16 * 1024
    async with running_worker(
        SmallSendBuffer(), max_pending_out=limit, read_chunk=chunk
    ) as w:
        reader, writer = await connect(w.tcp_port, rcvbuf=4096)
        payload = os.urandom(4 << 20)
        peak = 0

        async def push() -> None:
            nonlocal peak
            for off in range(0, len(payload), 64 * 1024):
                writer.write(payload[off : off + 64 * 1024])
                await writer.drain()
                peak = max(peak, w.stats().pending_out)
            writer.write_eof()

        pusher = asyncio.create_task(push())
        await eventually(lambda: w.stats().read_pauses >= 1, what="pause")
        # Reading is paused, so the client's writes back up behind it.
        # Sample the server while it is stuck, then start reading.
        for _ in range(20):
            await asyncio.sleep(0.005)
            peak = max(peak, w.stats().pending_out)
        echoed = await read_until_eof(reader, within=20)
        await pusher
        writer.close()
        assert echoed == payload
        assert 0 < peak <= limit + chunk
        assert w.stats().read_pauses >= 1


class Streamer(RecordingHandler):
    """Sends ``chunks`` chunks on request, pausing while backed up."""

    def __init__(self, chunks: int, size: int) -> None:
        super().__init__()
        self.remaining = 0
        self.chunks = chunks
        self.chunk = bytes(range(256)) * (size // 256)
        self.writable_calls = 0

    def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
        self.remaining = self.chunks
        self.pump(conn)
        return len(data)

    def on_writable(self, conn: Connection) -> None:
        self.writable_calls += 1
        self.pump(conn)

    def pump(self, conn: Connection) -> None:
        while self.remaining and conn.writable:
            conn.send(self.chunk)
            self.remaining -= 1
        if not self.remaining:
            conn.close()


def test_on_writable_resumes_a_producer() -> None:
    h = Streamer(chunks=10, size=256)
    shard = Shard(0, h, RuntimeConfig(max_pending_out=600))
    conn = Connection(shard)
    t = FakeTransport(conn)
    conn.connection_made(t)
    t.kernel_room = 0
    t.feed(b"go")
    assert h.remaining == 7  # 768 bytes queued > 600: paused
    assert not conn.writable
    t.drain(500)
    assert h.writable_calls == 1
    while conn.state is not State.DEAD:
        t.drain(256)
    assert bytes(t.sent) == h.chunk * 10
    assert shard.snapshot().read_pauses >= 2


def test_on_writable_errors_close_the_connection(log_stream: io.StringIO) -> None:
    class Broken(RecordingHandler):
        def on_writable(self, conn: Connection) -> None:
            raise RuntimeError("producer failed")

    shard = Shard(0, Broken(), RuntimeConfig(max_pending_out=10))
    conn = Connection(shard)
    t = FakeTransport(conn)
    conn.connection_made(t)
    t.kernel_room = 0
    t.feed(b"x" * 20)
    t.drain()
    assert conn.state is State.DEAD
    assert "producer failed" in log_stream.getvalue()


async def test_streaming_to_a_slow_reader_stays_bounded() -> None:
    limit = 64 * 1024
    h = Streamer(chunks=128, size=16 * 1024)

    class SmallBufferStreamer(SmallSendBuffer, Streamer):
        pass

    handler = SmallBufferStreamer(chunks=128, size=16 * 1024)
    async with running_worker(handler, max_pending_out=limit) as w:
        reader, writer = await connect(w.tcp_port, rcvbuf=4096)
        writer.write(b"go")
        peak = 0
        received = bytearray()
        while True:
            peak = max(peak, w.stats().pending_out)
            chunk = await asyncio.wait_for(reader.read(8192), 10)
            if not chunk:
                break
            received += chunk
        writer.close()
    assert bytes(received) == h.chunk * 128
    assert peak <= limit + 16 * 1024
    assert handler.writable_calls > 0
