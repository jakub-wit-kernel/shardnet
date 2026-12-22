# SPDX-License-Identifier: Apache-2.0
"""State one worker shares between its connections.

The C engine keeps this in ``struct worker``: the handler, the limits,
the counters, the activity-ordered connection list and one read buffer
reused for every ``recv``. Only the worker's own loop touches a shard, so
nothing here is locked.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import TYPE_CHECKING

from shardnet.common.log import get_logger

from .config import RuntimeConfig
from .handler import Handler
from .idle import IdleList
from .stats import Stats

if TYPE_CHECKING:
    from .connection import Connection

__all__ = ["Shard"]

log = get_logger("runtime")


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
        self.live: IdleList[Connection] = IdleList()
        # Every read lands here; only unconsumed bytes are ever copied.
        self.scratch = memoryview(bytearray(config.read_chunk))
        self.draining = False
        """Set by a stopping worker: new connections are turned away."""
        self._next_id = 0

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
