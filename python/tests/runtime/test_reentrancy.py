# SPDX-License-Identifier: Apache-2.0
"""on_close must run once and never re-enter the close path.

The C engine once re-entered conn_destroy() when on_close called
sn_conn_send() on a reset socket. These tests pin the fixed behaviour.
"""

from __future__ import annotations

import io

import pytest

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection, ConnectionClosedError, State
from shardnet.runtime.shard import Shard

from .fakes import FakeTransport, RecordingHandler


class Reentrant(RecordingHandler):
    """on_close tries everything a careless handler might."""

    def __init__(self) -> None:
        super().__init__()
        self.send_errors = 0
        self.states: list[State] = []

    def on_close(self, conn: Connection) -> None:
        super().on_close(conn)
        self.states.append(conn.state)
        try:
            conn.send(b"farewell")
        except ConnectionClosedError:
            self.send_errors += 1
        conn.close()
        conn.abort()


def make(handler: RecordingHandler) -> tuple[Shard, Connection, FakeTransport]:
    shard = Shard(0, handler, RuntimeConfig())
    conn = Connection(shard)
    t = FakeTransport(conn)
    conn.connection_made(t)
    return shard, conn, t


def test_send_and_close_are_rejected_inside_on_close() -> None:
    h = Reentrant()
    shard, conn, t = make(h)
    conn.close()
    assert h.closes() == 1
    assert h.states == [State.FINAL]
    assert h.send_errors == 1
    assert conn.state is State.DEAD
    assert not t.sent
    assert shard.snapshot().closed == 1


def test_failed_send_in_on_data_runs_on_close_once() -> None:
    h = Reentrant()
    shard, conn, t = make(h)
    t.fail_writes = True
    t.feed(b"ping")
    assert h.closes() == 1
    assert h.send_errors == 1
    assert conn.state is State.DEAD
    snap = shard.snapshot()
    assert snap.closed == 1
    assert snap.active == 0


def test_on_close_runs_inside_the_failing_send() -> None:
    order: list[str] = []

    class Tracing(RecordingHandler):
        def on_close(self, conn: Connection) -> None:
            order.append("on_close")

    _, conn, t = make(Tracing())
    t.fail_writes = True
    with pytest.raises(ConnectionClosedError):
        conn.send(b"x")
    order.append("send returned")
    assert order == ["on_close", "send returned"]


def test_unhandled_send_error_in_on_close_is_not_a_crash(
    log_stream: io.StringIO,
) -> None:
    class Careless(RecordingHandler):
        def on_close(self, conn: Connection) -> None:
            conn.send(b"bye")

    _, conn, t = make(Careless())
    t.reset()
    assert conn.state is State.DEAD
    out = log_stream.getvalue()
    assert "send from on_close rejected" in out
    assert "Traceback" not in out


def test_close_from_on_data_then_peer_reset() -> None:
    def close_now(conn: Connection, data: memoryview | bytes) -> int:
        conn.send(b"reply")
        conn.close()
        return len(data)

    h = RecordingHandler(close_now)
    _, conn, t = make(h)
    t.kernel_room = 0
    t.feed(b"q")
    assert conn.state is State.CLOSING
    t.reset()
    assert conn.state is State.DEAD
    assert h.closes() == 1


def test_abort_from_on_open_does_not_double_close() -> None:
    class AbortOnOpen(RecordingHandler):
        def on_open(self, conn: Connection) -> None:
            super().on_open(conn)
            conn.abort()

    h = AbortOnOpen()
    shard, conn, _ = make(h)
    assert conn.state is State.DEAD
    assert h.closes() == 1
    assert shard.snapshot().closed == 1
