# SPDX-License-Identifier: Apache-2.0
"""Per-route concurrency limits with a bounded, timed wait queue.

A route may run at most ``limit`` requests at once. Up to ``queue``
more wait for a slot, each for at most ``timeout`` seconds; anything
beyond that is shed immediately. Both outcomes become a 503, and
shedding early keeps a slow upstream from accumulating an unbounded
backlog of waiting requests (and their memory) in the gateway.

A freed slot is handed straight to the oldest waiter, so waiters are
served in arrival order and a newcomer cannot overtake them.
"""

from __future__ import annotations

import asyncio
import collections
from typing import Any

__all__ = ["ConcurrencyLimiter", "LimitExceededError"]


class LimitExceededError(Exception):
    """No slot: the queue was full (``shed``) or the wait timed out."""

    def __init__(self, shed: bool) -> None:
        super().__init__("queue full" if shed else "timed out waiting for a slot")
        self.shed = shed


class ConcurrencyLimiter:
    """At most ``limit`` holders; at most ``queue`` waiters."""

    def __init__(self, limit: int, queue: int = 0, timeout: float = 1.0) -> None:
        if limit < 1 or queue < 0:
            raise ValueError("concurrency limit must be >= 1 and queue >= 0")
        self.limit = limit
        self.queue = queue
        self.timeout = timeout
        self.active = 0
        self._waiters: collections.deque[asyncio.Future[None]] = collections.deque()
        self.shed = 0
        self.timed_out = 0

    @property
    def waiting(self) -> int:
        return len(self._waiters)

    async def acquire(self) -> None:
        """Take a slot, waiting in line if allowed; raise LimitExceededError."""
        if self.active < self.limit and not self._waiters:
            self.active += 1
            return
        if len(self._waiters) >= self.queue:
            self.shed += 1
            raise LimitExceededError(shed=True)
        waiter = asyncio.get_running_loop().create_future()
        self._waiters.append(waiter)
        try:
            # Not wait_for: on Python 3.11 it can swallow a cancellation
            # that races with the result, leaving a cancelled task running.
            async with asyncio.timeout(self.timeout):
                await asyncio.shield(waiter)
        except BaseException as exc:
            if waiter.done():
                # release() handed us the slot just as we gave up: pass it on.
                self.release()
            else:
                waiter.cancel()
                self._waiters.remove(waiter)
            if isinstance(exc, TimeoutError):
                self.timed_out += 1
                raise LimitExceededError(shed=False) from None
            raise

    def release(self) -> None:
        """Free a slot, handing it to the oldest waiter if there is one."""
        while self._waiters:
            waiter = self._waiters.popleft()
            if not waiter.done():
                waiter.set_result(None)  # the slot moves to the waiter
                return
        self.active -= 1

    def status(self) -> dict[str, Any]:
        return {
            "limit": self.limit,
            "active": self.active,
            "waiting": self.waiting,
            "shed": self.shed,
            "timed_out": self.timed_out,
        }
