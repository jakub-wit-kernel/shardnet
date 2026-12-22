# SPDX-License-Identifier: Apache-2.0
"""Peer EOF: queued output is flushed before the connection closes."""

from __future__ import annotations

import io

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection, State
from shardnet.runtime.shard import Shard

from .fakes import FakeTransport, RecordingHandler


def make(handler: RecordingHandler) -> tuple[Connection, FakeTransport]:
    conn = Connection(Shard(0, handler, RuntimeConfig()))
    t = FakeTransport(conn)
    conn.connection_made(t)
    return conn, t


def test_half_close_with_nothing_queued_closes_at_once(
    log_stream: io.StringIO,
) -> None:
    h = RecordingHandler()
    conn, t = make(h)
    t.feed(b"abc")
    t.feed_eof()
    assert conn.peer_eof
    assert conn.state is State.DEAD
    assert bytes(t.sent) == b"abc"
    assert h.closes() == 1
    assert "closed (peer eof)" in log_stream.getvalue()


def test_half_close_flushes_queued_output() -> None:
    h = RecordingHandler()
    conn, t = make(h)
    t.kernel_room = 1000
    payload = bytes(range(256)) * 40
    t.feed(payload)
    t.feed_eof()
    assert conn.state is State.CLOSING
    assert h.closes() == 0
    assert not t.reading
    t.drain(5000)
    assert conn.state is State.CLOSING
    t.drain()
    assert bytes(t.sent) == payload
    assert conn.state is State.DEAD
    assert h.closes() == 1


def test_half_close_while_paused_still_flushes() -> None:
    h = RecordingHandler()
    conn = Connection(Shard(0, h, RuntimeConfig(max_pending_out=100)))
    t = FakeTransport(conn)
    conn.connection_made(t)
    t.kernel_room = 0
    t.feed(b"p" * 150)
    assert conn.read_paused
    t.feed_eof()
    assert conn.state is State.CLOSING
    t.drain()
    assert bytes(t.sent) == b"p" * 150
    assert conn.state is State.DEAD


def test_unconsumed_input_is_dropped_at_half_close() -> None:
    h = RecordingHandler(lambda conn, data: 0)
    conn, t = make(h)
    t.feed(b"partial")
    assert conn.pending_in == 7
    t.feed_eof()
    assert conn.pending_in == 0
    assert conn.state is State.DEAD
