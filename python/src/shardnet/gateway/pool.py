# SPDX-License-Identifier: Apache-2.0
"""Keep-alive connection pools, one per upstream endpoint.

A finished exchange parks its connection if it is still reusable, and
the next request to the endpoint takes the most recently parked one:
the most recently used connection is the least likely to have been
closed by the upstream's own idle timer. At most ``max_idle``
connections are parked, each for at most ``idle_timeout`` seconds.

A parked connection can still turn out to be dead when it is used (the
upstream closed it while the request was being written). The proxy
learns from :meth:`ConnectionPool.acquire` whether the connection was
reused, and treats such a failure as retryable.

When a reload drops an endpoint its pool is *retired*: idle
connections close at once and connections still carrying requests
from the old configuration close when those requests finish.
"""

from __future__ import annotations

import collections
import time
from collections.abc import Callable

from .upstream import UpstreamConnection

__all__ = ["ConnectionPool"]


class ConnectionPool:
    """Idle keep-alive connections to one ``host:port``."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        max_idle: int = 16,
        idle_timeout: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.host = host
        self.port = port
        self.max_idle = max_idle
        self.idle_timeout = idle_timeout
        self._clock = clock
        self._idle: collections.deque[UpstreamConnection] = collections.deque()
        self.retired = False
        self.opened = 0
        self.reused = 0
        self.active = 0

    @property
    def idle(self) -> int:
        return len(self._idle)

    async def acquire(self, connect_timeout: float) -> tuple[UpstreamConnection, bool]:
        """A live connection, and whether it was reused from the pool."""
        now = self._clock()
        while self._idle:
            conn = self._idle.pop()
            if conn.is_closed or now - conn.idle_since > self.idle_timeout:
                conn.close()
                continue
            self.reused += 1
            self.active += 1
            return conn, True
        conn = await UpstreamConnection.open(
            self.host, self.port, connect_timeout=connect_timeout
        )
        self.opened += 1
        self.active += 1
        return conn, False

    def release(self, conn: UpstreamConnection, reusable: bool) -> None:
        """Return a connection after an exchange; park it if possible."""
        self.active -= 1
        if not reusable or self.retired or conn.is_closed or self.max_idle == 0:
            conn.close()
            return
        conn.idle_since = self._clock()
        self._idle.append(conn)
        while len(self._idle) > self.max_idle:
            self._idle.popleft().close()

    def discard(self, conn: UpstreamConnection) -> None:
        """Give up a connection that will not come back (failed or tunnelled)."""
        self.active -= 1
        conn.abort()

    def detach(self, conn: UpstreamConnection) -> None:
        """Forget a connection that now belongs to someone else (a tunnel)."""
        self.active -= 1

    def sweep(self) -> int:
        """Close connections idle for longer than ``idle_timeout``."""
        now = self._clock()
        keep = collections.deque(
            c
            for c in self._idle
            if not c.is_closed and now - c.idle_since <= self.idle_timeout
        )
        closed = len(self._idle) - len(keep)
        for conn in self._idle:
            if conn not in keep:
                conn.close()
        self._idle = keep
        return closed

    def retire(self) -> None:
        """Stop pooling: close idle connections now, the rest when released."""
        self.retired = True
        while self._idle:
            self._idle.pop().close()

    def status(self) -> dict[str, int]:
        return {
            "idle": self.idle,
            "active": self.active,
            "opened": self.opened,
            "reused": self.reused,
        }
