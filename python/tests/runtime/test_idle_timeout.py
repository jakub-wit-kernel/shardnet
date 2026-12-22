# SPDX-License-Identifier: Apache-2.0
"""Idle timeouts: the per-worker sweep and its single timer."""

from __future__ import annotations

import asyncio
import time

import pytest

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection, State
from shardnet.runtime.shard import Shard

from .fakes import FakeTransport, RecordingHandler
from .netutil import connect, eventually, read_until_eof, running_worker


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def open_conns(shard: Shard, n: int, clock: Clock) -> list[FakeTransport]:
    out = []
    for _ in range(n):
        conn = Connection(shard)
        t = FakeTransport(conn)
        conn.connection_made(t)
        out.append(t)
        clock.now += 1.0
    return out


def test_sweep_closes_only_expired_connections() -> None:
    clock = Clock()
    h = RecordingHandler()
    shard = Shard(0, h, RuntimeConfig(idle_timeout=10.0), clock=clock)
    ts = open_conns(shard, 3, clock)  # opened at 100, 101, 102
    clock.now = 111.0
    assert shard.sweep_idle(clock.now) == 2
    assert [t.lost for t in ts] == [True, True, False]
    snap = shard.snapshot()
    assert snap.timeouts == 2
    assert snap.closed == 2
    assert snap.active == 1
    assert h.closes() == 2


def test_reads_and_sends_defer_the_timeout() -> None:
    clock = Clock()
    shard = Shard(0, RecordingHandler(), RuntimeConfig(idle_timeout=10.0), clock=clock)
    reader, sender, quiet = open_conns(shard, 3, clock)
    clock.now = 108.0
    reader.feed(b"x")
    assert isinstance(sender.protocol, Connection)
    sender.protocol.send(b"y")
    clock.now = 115.0
    assert shard.sweep_idle(clock.now) == 1
    assert quiet.lost
    assert not reader.lost
    assert not sender.lost
    clock.now = 118.0
    assert shard.sweep_idle(clock.now) == 2


def test_closing_connections_time_out_too() -> None:
    clock = Clock()
    shard = Shard(0, RecordingHandler(), RuntimeConfig(idle_timeout=5.0), clock=clock)
    (t,) = open_conns(shard, 1, clock)
    conn = t.protocol
    assert isinstance(conn, Connection)
    t.kernel_room = 0
    conn.send(b"never read")
    conn.close()
    assert conn.state is State.CLOSING
    clock.now += 10
    assert shard.sweep_idle(clock.now) == 1
    assert conn.state is State.DEAD


def test_disabled_timeout_never_sweeps() -> None:
    clock = Clock()
    shard = Shard(0, RecordingHandler(), RuntimeConfig(), clock=clock)
    open_conns(shard, 2, clock)
    clock.now += 1e9
    assert shard.sweep_idle(clock.now) == 0


async def test_idle_connection_is_closed_by_the_worker_timer() -> None:
    async with running_worker(RecordingHandler(), idle_timeout=0.2) as w:
        reader, writer = await connect(w.tcp_port)
        started = time.monotonic()
        assert await read_until_eof(reader) == b""
        assert time.monotonic() - started >= 0.15
        await eventually(lambda: w.stats().timeouts == 1, what="timeout counted")
        writer.close()


async def test_active_connection_outlives_the_timeout() -> None:
    async with running_worker(RecordingHandler(), idle_timeout=0.3) as w:
        reader, writer = await connect(w.tcp_port)
        quiet_reader, quiet_writer = await connect(w.tcp_port)
        quiet_closed = asyncio.create_task(read_until_eof(quiet_reader))
        for _ in range(12):
            writer.write(b"ping")
            assert await asyncio.wait_for(reader.readexactly(4), 5) == b"ping"
            await asyncio.sleep(0.05)
        assert quiet_closed.done()
        assert w.stats().active == 1
        assert w.stats().timeouts == 1
        writer.close()
        quiet_writer.close()


async def test_timer_rearms_after_the_list_empties() -> None:
    async with running_worker(RecordingHandler(), idle_timeout=0.1) as w:
        for expected in (1, 2):
            reader, writer = await connect(w.tcp_port)
            assert await read_until_eof(reader) == b""
            writer.close()
            await eventually(lambda n=expected: w.stats().timeouts == n)


def test_lifetimes_of_closed_connections_are_recorded() -> None:
    clock = Clock()
    shard = Shard(0, RecordingHandler(), RuntimeConfig(), clock=clock)
    first, second = open_conns(shard, 2, clock)  # opened at 100 and 101
    clock.now = 103.5
    first.reset()
    clock.now = 104.0
    second.reset()
    report = shard.report()
    assert report.stats.closed == 2
    assert report.lifetimes.total == 2
    assert report.lifetimes.min == pytest.approx(3_000_000, rel=0.01)
    assert report.lifetimes.max == pytest.approx(3_500_000, rel=0.01)
    shard.lifetimes.reset()
    assert report.lifetimes.total == 2
