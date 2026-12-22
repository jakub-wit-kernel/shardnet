# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from collections import deque

import pytest

from shardnet.bench.schedule import OpenLoop, Schedule
from shardnet.bench.stats import Recorder

MS = 1_000_000
S = 1_000_000_000


class FakeConn:
    """A connection whose replies the test delivers by hand."""

    def __init__(self, depth: int = 1) -> None:
        self.depth = depth
        self.inflight: deque[int] = deque()
        self.sent: list[int] = []
        self.alive = True

    @property
    def pending(self) -> int:
        return len(self.inflight)

    def send(self, intended_ns: int, count: int = 1) -> None:
        assert len(self.inflight) + count <= self.depth
        for _ in range(count):
            self.inflight.append(intended_ns)
            self.sent.append(intended_ns)

    def expire(self, now_ns: int) -> None:
        pass

    def close(self) -> None:
        self.alive = False


def test_intended_times_are_evenly_spaced() -> None:
    s = Schedule(1000, start_ns=5 * S)
    assert [s.intended(i) for i in range(4)] == [
        5 * S,
        5 * S + MS,
        5 * S + 2 * MS,
        5 * S + 3 * MS,
    ]


def test_due_counts_requests_whose_time_has_come() -> None:
    s = Schedule(1000, start_ns=S)
    assert s.due(S - 1) == 0
    assert s.due(S) == 1
    assert s.due(S + MS - 1) == 1
    assert s.due(S + MS) == 2
    assert s.due(S + S) == 1001


@pytest.mark.parametrize("rate", [1, 3, 7.5, 333.3, 1000, 12_345.678, 1e6])
def test_due_is_the_exact_inverse_of_intended(rate: float) -> None:
    s = Schedule(rate, start_ns=123)
    for i in range(0, 5000, 7):
        t = s.intended(i)
        assert s.due(t) == i + 1
        assert s.due(t - 1) <= i


@pytest.mark.parametrize("rate", [3, 7.5, 333.3, 12_345.678])
def test_no_drift_over_a_long_run(rate: float) -> None:
    s = Schedule(rate, start_ns=0)
    hour = 3600 * S
    assert s.due(hour) == pytest.approx(rate * 3600 + 1, abs=1)


def test_rate_must_be_positive() -> None:
    with pytest.raises(ValueError, match="rate"):
        Schedule(0, 0)
    with pytest.raises(ValueError, match="small"):
        Schedule(1e-9, 0)


def test_dispatch_sends_only_due_requests() -> None:
    loop = OpenLoop(Schedule(100, start_ns=0), total_slots=4)
    conn = FakeConn(depth=4)
    loop.add_capacity(conn, 4)
    assert loop.dispatch(0) == 1
    assert loop.dispatch(5 * MS) == 0
    assert loop.dispatch(25 * MS) == 2
    assert conn.sent == [0, 10 * MS, 20 * MS]
    assert loop.next_due_ns() == 30 * MS
    assert loop.free_slots == 1


def test_requests_wait_for_capacity_without_losing_their_time() -> None:
    loop = OpenLoop(Schedule(1000, start_ns=0), total_slots=1)
    conn = FakeConn(depth=1)
    loop.add_capacity(conn, 1)
    loop.dispatch(0)
    assert loop.backlog(10 * MS) == 10
    conn.inflight.clear()
    loop.add_capacity(conn, 1)
    assert loop.dispatch(10 * MS) == 1
    assert conn.sent == [0, MS]  # request 1 keeps its intended time
    assert loop.backlog(10 * MS) == 9


def test_dead_connections_are_skipped() -> None:
    loop = OpenLoop(Schedule(1000, start_ns=0), total_slots=2)
    dead, live = FakeConn(), FakeConn()
    loop.add_capacity(dead, 1)
    loop.add_capacity(live, 1)
    dead.alive = False
    assert loop.dispatch(0) == 1
    assert live.sent == [0]
    assert dead.sent == []


def test_stale_entries_are_pruned() -> None:
    loop = OpenLoop(Schedule(1, start_ns=0), total_slots=4)
    for _ in range(100):
        conn = FakeConn()
        loop.add_capacity(conn, 1)
        conn.alive = False
    assert loop.free_slots <= 64


def test_coordinated_omission_is_corrected() -> None:
    """A 100 ms stall delays every request scheduled during it.

    The server answers nothing until t=100ms, then answers instantly.
    An open loop at 1000 req/s must record ~100 requests whose latency
    is spread between 0 and 100 ms, not a single slow one.
    """
    now = 0
    rec = Recorder(lambda: now)
    rec.start_measuring(0)
    loop = OpenLoop(Schedule(1000, start_ns=0), total_slots=1)
    conn = FakeConn(depth=1)
    loop.add_capacity(conn, 1)
    loop.dispatch(now)
    now = 100 * MS
    while conn.inflight:
        rec.record(now - conn.inflight.popleft(), now)
        loop.add_capacity(conn, 1)
        loop.dispatch(now)
    assert rec.requests == 101
    assert rec.hist.max == 100 * MS
    assert 45 * MS <= rec.hist.percentile(50) <= 55 * MS
    assert rec.hist.percentile(10) <= 12 * MS
