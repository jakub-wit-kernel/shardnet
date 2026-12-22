# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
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
