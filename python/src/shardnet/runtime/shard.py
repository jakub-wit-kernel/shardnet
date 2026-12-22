# SPDX-License-Identifier: Apache-2.0
"""State one worker shares between its connections.

The C engine keeps this in ``struct worker``: the handler, the limits,
the counters, the activity-ordered connection list and one read buffer
reused for every ``recv``. Only the worker's own loop touches a shard, so
nothing here is locked.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from shardnet.common.histogram import Histogram
from shardnet.common.log import get_logger

from .config import RuntimeConfig
from .handler import Handler
from .idle import IdleList
from .stats import Stats, WorkerReport

if TYPE_CHECKING:
    from .connection import Connection

__all__ = ["Shard"]

log = get_logger("runtime")

# The sweep timer fires this much after the oldest connection expires, so
# float rounding can never make it wake just early and spin.
_SWEEP_SLACK = 0.001


class Shard:
    """Per-worker connection registry, counters and shared read buffer."""

    def __init__(
        self,
        index: int,
        handler: Handler,
        config: RuntimeConfig,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.index = index
        self.handler = handler
        self.config = config
        self.clock = clock
        self.stats = Stats()
        self.lifetimes = Histogram()
        """Microseconds from accept to close of every closed connection."""
        self.live: IdleList[Connection] = IdleList()
        # Every read lands here; only unconsumed bytes are ever copied.
        self.scratch = memoryview(bytearray(config.read_chunk))
        self.draining = False
        """Set by a stopping worker: new connections are turned away."""
        self._next_id = 0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._empty: asyncio.Event | None = None

    def next_id(self) -> int:
        """Connection ids carry the worker index in the top 16 bits."""
        self._next_id += 1
        return (self.index << 48) | self._next_id

    def admit(self) -> bool:
        """Whether a just-accepted connection may stay; counts rejections.

        asyncio has already accepted the socket, as the C engine does on
        purpose: leaving it queued would not reduce the work, and the peer
        learns at once that it was turned away.
        """
        if self.draining or len(self.live) >= self.config.max_conns_per_worker:
            self.stats.rejected += 1
            return False
        return True

    def register(self, conn: Connection) -> None:
        self.live.touch(conn, self.clock())
        self.stats.accepted += 1
        if self._timer is None:
            self._arm()

    def touch(self, conn: Connection) -> None:
        if conn in self.live:
            self.live.touch(conn, self.clock())

    def unregister(self, conn: Connection, flushed: int) -> None:
        """Count a closed connection that wrote ``flushed`` bytes.

        asyncio empties a transport's buffer before reporting a reset, so
        output discarded by a peer reset is counted as sent; every other
        close path measures it exactly.
        """
        if self.live.remove(conn):
            self.stats.closed += 1
            self.stats.bytes_out += flushed
            lifetime = self.clock() - conn.opened_at
            self.lifetimes.record(max(0, round(lifetime * 1e6)))
            if not self.live and self._empty is not None:
                self._empty.set()

    async def wait_empty(self) -> None:
        """Wait until no connection is left."""
        if not self.live:
            return
        if self._empty is None or self._empty.is_set():
            self._empty = asyncio.Event()
        await self._empty.wait()

    def force_close_all(self, why: str) -> int:
        """Close every connection now, dropping queued output."""
        conns = list(self.live)
        for conn in conns:
            conn._destroy(why)
        return len(conns)

    # ---- idle timeouts ------------------------------------------------------

    def start_timers(self, loop: asyncio.AbstractEventLoop) -> None:
        """Begin sweeping idle connections on ``loop``."""
        self._loop = loop
        self._arm()

    def stop_timers(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        self._loop = None

    def sweep_idle(self, now: float) -> int:
        """Close every connection idle for ``idle_timeout``; returns how many."""
        timeout = self.config.idle_timeout
        if timeout <= 0:
            return 0
        expired = self.live.expired(now, timeout)
        for conn in expired:
            self.stats.timeouts += 1
            conn._destroy("idle timeout")
        return len(expired)

    def _arm(self) -> None:
        """One timer per worker, set for the oldest connection's expiry."""
        if self._loop is None or self.config.idle_timeout <= 0:
            return
        expiry = self.live.next_expiry(self.config.idle_timeout)
        if expiry is None:
            return  # register() re-arms when a connection arrives
        delay = max(0.0, expiry - self.clock()) + _SWEEP_SLACK
        self._timer = self._loop.call_later(delay, self._on_timer)

    def _on_timer(self) -> None:
        self._timer = None
        self.sweep_idle(self.clock())
        self._arm()

    def report(self) -> WorkerReport:
        """A snapshot of the stats and a copy of the lifetime histogram."""
        hist = Histogram()
        hist.merge(self.lifetimes)
        return WorkerReport(self.snapshot(), hist)

    def snapshot(self) -> Stats:
        """Counters plus the gauges measured from live connections now."""
        out = self.stats.copy()
        out.active = len(self.live)
        pending = 0
        for conn in self.live:
            queued = conn.pending_out
            pending += queued
            out.bytes_out += conn.bytes_queued - queued
        out.pending_out = pending
        return out
