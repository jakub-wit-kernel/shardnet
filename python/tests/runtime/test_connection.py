# SPDX-License-Identifier: Apache-2.0
"""The ``Connection`` protocol driven through a fake transport."""

from __future__ import annotations

import io

import pytest

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection, ConnectionClosedError, State
from shardnet.runtime.handler import Handler
from shardnet.runtime.shard import Shard

from .fakes import FakeTransport, RecordingHandler


def make(handler: Handler, **cfg: int) -> tuple[Shard, Connection, FakeTransport]:
    shard = Shard(2, handler, RuntimeConfig(**cfg))  # type: ignore[arg-type]
    conn = Connection(shard)
    transport = FakeTransport(conn)
    conn.connection_made(transport)
    return shard, conn, transport


def lines(conn: Connection, data: memoryview | bytes) -> int:
    """Consume complete lines only, echoing them."""
    end = bytes(data).rfind(b"\n") + 1
    if end:
        conn.send(data[:end])
    return end


def test_open_registers_and_calls_on_open() -> None:
    h = RecordingHandler()
    shard, conn, _ = make(h)
    assert conn.id >> 48 == 2
    assert conn.worker == 2
    assert conn.peer == ("127.0.0.1", 40000)
    assert conn.state is State.OPEN
    assert h.events == [("open", conn.id)]
    snap = shard.snapshot()
    assert snap.accepted == 1
    assert snap.active == 1


def test_ids_are_unique_per_worker() -> None:
    shard = Shard(0, RecordingHandler(), RuntimeConfig())
    ids = {shard.next_id() for _ in range(100)}
    assert len(ids) == 100


def test_echo_through_the_shared_scratch_buffer() -> None:
    h = RecordingHandler()
    shard, conn, t = make(h)
    t.feed(b"hello")
    t.feed(b"world")
    assert bytes(t.sent) == b"helloworld"
    assert h.data == [b"hello", b"world"]
    assert conn.pending_in == 0
    snap = shard.snapshot()
    assert snap.bytes_in == 10
    assert snap.bytes_out == 10


def test_unconsumed_input_is_presented_again_with_new_data() -> None:
    h = RecordingHandler(lines)
    _, conn, t = make(h)
    t.feed(b"ab")
    assert conn.pending_in == 2
    t.feed(b"c\nd")
    assert h.data == [b"ab", b"abc\nd"]
    assert bytes(t.sent) == b"abc\n"
    assert conn.pending_in == 1
    t.feed(b"e\n")
    assert h.data[-1] == b"de\n"
    assert bytes(t.sent) == b"abc\nde\n"
    assert conn.pending_in == 0


def test_reads_larger_than_the_scratch_buffer_arrive_in_chunks() -> None:
    h = RecordingHandler()
    _, _, t = make(h, read_chunk=4)
    t.feed(b"0123456789")
    assert h.data == [b"0123", b"4567", b"89"]
    assert bytes(t.sent) == b"0123456789"


def test_handler_may_keep_a_view_of_pending_input() -> None:
    kept: list[memoryview] = []

    def keep_view(conn: Connection, data: memoryview | bytes) -> int:
        assert isinstance(data, memoryview)
        kept.append(data[:1])
        return 1

    h = RecordingHandler(keep_view)
    _, conn, t = make(h)
    t.feed(b"abc")
    t.feed(b"d")
    t.feed(b"e")
    assert h.data == [b"abc", b"bcd", b"cde"]
    assert conn.pending_in == 2


def test_send_copies_views_that_must_be_buffered() -> None:
    h = RecordingHandler()
    _, _, t = make(h)
    t.kernel_room = 2
    t.feed(b"abcd")
    t.feed(b"wxyz")
    t.drain()
    assert bytes(t.sent) == b"abcdwxyz"


def test_minus_one_closes_immediately() -> None:
    h = RecordingHandler(lambda conn, data: -1)
    shard, conn, t = make(h)
    t.feed(b"x")
    assert conn.state is State.DEAD
    assert t.lost
    assert h.closes() == 1
    snap = shard.snapshot()
    assert snap.closed == 1
    assert snap.active == 0


@pytest.mark.parametrize("bad", [5, -2, True, "1", None])
def test_invalid_consumed_counts_close(bad: object, log_stream: io.StringIO) -> None:
    h = RecordingHandler(lambda conn, data: bad)  # type: ignore[arg-type,return-value]
    _, conn, t = make(h)
    t.feed(b"abc")
    assert conn.state is State.DEAD
    assert h.closes() == 1
    assert "on_data consumed" in log_stream.getvalue()


def test_exception_in_on_data_closes(log_stream: io.StringIO) -> None:
    def boom(conn: Connection, data: memoryview | bytes) -> int:
        raise RuntimeError("bad frame")

    h = RecordingHandler(boom)
    _, conn, t = make(h)
    t.feed(b"abc")
    assert conn.state is State.DEAD
    assert t.lost
    assert "bad frame" in log_stream.getvalue()


def test_exception_in_on_open_closes() -> None:
    class Failing(RecordingHandler):
        def on_open(self, conn: Connection) -> None:
            raise RuntimeError("no")

    h = Failing()
    shard, conn, t = make(h)
    assert conn.state is State.DEAD
    assert t.lost
    assert h.closes() == 1
    assert shard.snapshot().closed == 1


def test_exception_in_on_close_still_closes() -> None:
    class Failing(RecordingHandler):
        def on_close(self, conn: Connection) -> None:
            raise RuntimeError("no")

    shard, conn, t = make(Failing())
    t.reset()
    assert conn.state is State.DEAD
    assert shard.snapshot().active == 0


def test_peer_reset_runs_on_close_once() -> None:
    h = RecordingHandler()
    _, conn, t = make(h)
    t.reset()
    assert conn.state is State.DEAD
    assert h.closes() == 1
    conn.connection_lost(None)
    assert h.closes() == 1


def test_send_on_dead_connection_raises() -> None:
    _, conn, t = make(RecordingHandler())
    t.reset()
    with pytest.raises(ConnectionClosedError):
        conn.send(b"late")


def test_send_failure_closes_and_raises() -> None:
    h = RecordingHandler()
    _, conn, t = make(h)
    t.fail_writes = True
    with pytest.raises(ConnectionClosedError):
        conn.send(b"x")
    assert conn.state is State.DEAD
    assert h.closes() == 1


def test_send_failure_inside_on_data_closes_quietly(log_stream: io.StringIO) -> None:
    h = RecordingHandler()
    _, conn, t = make(h)
    t.fail_writes = True
    t.feed(b"x")
    assert conn.state is State.DEAD
    assert h.closes() == 1
    assert "Traceback" not in log_stream.getvalue()


def test_empty_send_is_a_no_op() -> None:
    _, conn, t = make(RecordingHandler())
    conn.send(b"")
    assert conn.bytes_queued == 0
    assert not t.sent


def test_bytes_out_counts_only_what_left_the_process() -> None:
    def big_reply(conn: Connection, data: memoryview | bytes) -> int:
        conn.send(b"r" * 100)
        return len(data)

    shard, _, t = make(RecordingHandler(big_reply))
    t.kernel_room = 30
    t.feed(b"q")
    snap = shard.snapshot()
    assert snap.bytes_out == 30
    assert snap.pending_out == 70
    t.drain(20)
    assert shard.snapshot().bytes_out == 50
    t.drain()
    t.reset()
    snap = shard.snapshot()
    assert snap.bytes_out == 100
    assert snap.pending_out == 0


def test_input_limit_closes_the_connection(log_stream: io.StringIO) -> None:
    h = RecordingHandler(lambda conn, data: 0)
    shard, conn, t = make(h, max_pending_in=8)
    t.feed(b"12345678")
    assert conn.state is State.OPEN
    assert conn.pending_in == 8
    t.feed(b"9")
    assert conn.state is State.DEAD
    assert t.lost
    assert h.closes() == 1
    assert shard.snapshot().closed == 1
    assert "unconsumed input" in log_stream.getvalue()


def test_input_limit_applies_to_what_is_left_after_consuming() -> None:
    def half(conn: Connection, data: memoryview | bytes) -> int:
        return len(data) // 2

    _, conn, t = make(RecordingHandler(half), max_pending_in=8)
    for _ in range(10):
        t.feed(b"ab")
    assert conn.state is State.OPEN
    assert conn.pending_in <= 8


def test_input_limit_on_the_first_read() -> None:
    h = RecordingHandler(lambda conn, data: 0)
    _, conn, t = make(h, max_pending_in=4, read_chunk=16)
    t.feed(b"0123456789")
    assert conn.state is State.DEAD


def test_close_with_nothing_queued_finishes_at_once() -> None:
    h = RecordingHandler()
    shard, conn, t = make(h)
    conn.close()
    assert conn.state is State.DEAD
    assert t.lost
    assert h.closes() == 1
    assert shard.snapshot().active == 0


def test_close_flushes_queued_output_first() -> None:
    h = RecordingHandler()
    _, conn, t = make(h)
    t.kernel_room = 0
    conn.send(b"goodbye")
    conn.close()
    assert conn.state is State.CLOSING
    assert h.closes() == 0
    assert not t.reading
    with pytest.raises(ConnectionClosedError):
        conn.send(b"more")
    t.drain()
    assert bytes(t.sent) == b"goodbye"
    assert conn.state is State.DEAD
    assert h.closes() == 1


def test_close_is_idempotent() -> None:
    h = RecordingHandler()
    _, conn, t = make(h)
    t.kernel_room = 0
    conn.send(b"x")
    conn.close()
    conn.close()
    t.drain()
    conn.close()
    assert h.closes() == 1
    assert conn.state is State.DEAD


def test_close_after_reply_from_on_data() -> None:
    def reply_and_close(conn: Connection, data: memoryview | bytes) -> int:
        conn.send(b"BYE\n")
        conn.close()
        return len(data)

    h = RecordingHandler(reply_and_close)
    _, conn, t = make(h)
    t.kernel_room = 2
    t.feed(b"QUIT\n")
    assert conn.state is State.CLOSING
    t.drain()
    assert bytes(t.sent) == b"BYE\n"
    assert conn.state is State.DEAD


def test_input_after_close_is_ignored() -> None:
    h = RecordingHandler()
    _, conn, t = make(h)
    t.kernel_room = 0
    conn.send(b"x")
    conn.close()
    conn.buffer_updated(0)
    assert h.data == []


def test_abort_discards_queued_output() -> None:
    h = RecordingHandler()
    shard, conn, t = make(h)
    t.kernel_room = 3
    conn.send(b"abcdef")
    conn.abort()
    assert conn.state is State.DEAD
    assert bytes(t.sent) == b"abc"
    assert h.closes() == 1
    snap = shard.snapshot()
    assert snap.bytes_out == 3
    assert snap.pending_out == 0
    conn.abort()
    assert h.closes() == 1


def test_abort_while_closing_stops_the_flush() -> None:
    h = RecordingHandler()
    _, conn, t = make(h)
    t.kernel_room = 0
    conn.send(b"stuck")
    conn.close()
    conn.abort()
    assert conn.state is State.DEAD
    assert h.closes() == 1
    assert not t.sent
