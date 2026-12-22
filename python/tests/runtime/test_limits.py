# SPDX-License-Identifier: Apache-2.0
"""Admission and resource limits, against fakes and real sockets."""

from __future__ import annotations

import asyncio
import contextlib

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection, State
from shardnet.runtime.shard import Shard

from .fakes import FakeTransport, RecordingHandler
from .netutil import connect, echo_once, eventually, read_until_eof, running_worker


def test_connections_over_the_limit_are_rejected() -> None:
    h = RecordingHandler()
    shard = Shard(0, h, RuntimeConfig(max_conns_per_worker=2))
    conns = [Connection(shard) for _ in range(3)]
    transports = [FakeTransport(c) for c in conns]
    for c, t in zip(conns, transports, strict=True):
        c.connection_made(t)
    assert [c.state for c in conns] == [State.OPEN, State.OPEN, State.DEAD]
    assert transports[2].lost
    assert len(h.events) == 2
    snap = shard.snapshot()
    assert snap.accepted == 2
    assert snap.rejected == 1
    assert snap.active == 2
    assert snap.closed == 0


def test_a_freed_slot_admits_the_next_connection() -> None:
    shard = Shard(0, RecordingHandler(), RuntimeConfig(max_conns_per_worker=1))
    first = Connection(shard)
    first.connection_made(FakeTransport(first))
    first.abort()
    second = Connection(shard)
    second.connection_made(FakeTransport(second))
    assert second.state is State.OPEN


def test_draining_shard_rejects_everything() -> None:
    shard = Shard(0, RecordingHandler(), RuntimeConfig())
    shard.draining = True
    conn = Connection(shard)
    conn.connection_made(FakeTransport(conn))
    assert conn.state is State.DEAD
    assert shard.snapshot().rejected == 1


async def test_limit_over_real_sockets() -> None:
    h = RecordingHandler()
    async with running_worker(h, max_conns_per_worker=2) as w:
        held = [await connect(w.tcp_port) for _ in range(2)]
        await eventually(lambda: w.stats().active == 2, what="two accepted")
        reader, writer = await connect(w.tcp_port)
        await eventually(lambda: w.stats().rejected == 1, what="rejection")
        # An abort may arrive as a reset rather than a clean EOF.
        with contextlib.suppress(ConnectionResetError):
            assert await read_until_eof(reader) == b""
        writer.close()
        for r, wr in held:
            wr.write(b"still served")
            assert await asyncio.wait_for(r.readexactly(12), 5) == b"still served"
        held[0][1].close()
        await eventually(lambda: w.stats().active == 1, what="slot freed")
        assert await echo_once(w.tcp_port, b"again") == b"again"
        held[1][1].close()
        assert len([e for e in h.events if e[0] == "open"]) == 3
