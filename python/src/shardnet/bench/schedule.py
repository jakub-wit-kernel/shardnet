# SPDX-License-Identifier: Apache-2.0
"""Constant-rate request schedule for the open-loop load model.

Request ``i`` is intended to go out at ``start + i / rate``. The times are
computed with integer arithmetic from the rate as a fraction, so they
never drift over a long run and :meth:`Schedule.due` is the exact inverse
of :meth:`Schedule.intended`.

:class:`OpenLoop` hands due requests to connections that have a free
pipeline slot. When every slot is busy, due requests simply wait: the
schedule is an index, not a queue, so a stalled server costs no memory.
Each request still carries its *intended* time, so the time it spent
waiting for a slot is part of its latency. That is the correction for
coordinated omission: a closed-loop client stops sending while the
server stalls and never records the requests it would have sent.
"""

from __future__ import annotations

from collections import deque
from fractions import Fraction

from .conn import Conn

__all__ = ["OpenLoop", "Schedule"]

_NS = 1_000_000_000


class Schedule:
    """Intended send times of a constant-rate arrival process."""

    __slots__ = ("_den", "_num", "rate", "start_ns")

    def __init__(self, rate: float, start_ns: int) -> None:
        if not rate > 0:
            raise ValueError("rate must be > 0")
        frac = Fraction(rate).limit_denominator(1_000_000)
        if frac <= 0:
            raise ValueError("rate is too small")
        self.rate = rate
        self.start_ns = start_ns
        self._num = frac.numerator  # requests ...
        self._den = frac.denominator  # ... per this many seconds

    def intended(self, i: int) -> int:
        """Send time of request ``i`` (0-based), in monotonic ns."""
        return self.start_ns + i * _NS * self._den // self._num

    def due(self, now_ns: int) -> int:
        """How many requests are due at ``now_ns``: all ``i`` with
        ``intended(i) <= now_ns``."""
        elapsed = now_ns - self.start_ns
        if elapsed < 0:
            return 0
        # intended(i) <= now  <=>  i * NS * den < (elapsed + 1) * num
        return -(-(elapsed + 1) * self._num // (_NS * self._den))


class OpenLoop:
    """Dispatches scheduled requests to connections with free slots."""

    __slots__ = ("_free", "_prune_at", "issued", "schedule")

    def __init__(self, schedule: Schedule, total_slots: int) -> None:
        self.schedule = schedule
        self.issued = 0
        self._free: deque[Conn] = deque()
        # Dead connections leave stale entries until popped; rebuild the
        # deque past this size so it stays bounded by the live slots.
        self._prune_at = max(2 * total_slots, 64)

    @property
    def free_slots(self) -> int:
        return len(self._free)

    def add_capacity(self, conn: Conn, n: int) -> None:
        self._free.extend([conn] * n)
        if len(self._free) > self._prune_at:
            self._free = deque(c for c in self._free if c.alive)

    def backlog(self, now_ns: int) -> int:
        """Requests due but not yet sent."""
        return max(self.schedule.due(now_ns) - self.issued, 0)

    def next_due_ns(self) -> int:
        return self.schedule.intended(self.issued)

    def dispatch(self, now_ns: int) -> int:
        """Send every due request that has a slot; return how many."""
        due = self.schedule.due(now_ns)
        free = self._free
        intended = self.schedule.intended
        sent = 0
        while self.issued < due and free:
            conn = free.popleft()
            if not conn.alive:
                continue
            conn.send(intended(self.issued))
            self.issued += 1
            sent += 1
        return sent
