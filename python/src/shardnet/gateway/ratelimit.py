# SPDX-License-Identifier: Apache-2.0
"""Rate limiting: token buckets, sliding windows and per-key tables.

Both algorithms answer one question per request: "allowed, or how many
seconds until it would be?". The wait becomes the Retry-After of the
429 response.

* :class:`TokenBucket` refills ``rate`` tokens per second up to
  ``burst``; a request takes one. It allows short bursts and enforces
  the long-run rate exactly.
* :class:`SlidingWindow` is the sliding-window counter: the count of the
  current fixed window plus the previous window's count weighted by how
  much of it still overlaps the sliding window. Two integers per key,
  and no burst at window edges as with plain fixed windows.

:class:`KeyedLimiter` keeps one limiter per key (client address, header
value, route) in an LRU table of bounded size. Keys are peer-chosen, so
the table must not grow without limit; evicting the least recently
seen key forgets its history, which errs on the side of allowing.
"""

from __future__ import annotations

import abc
import collections
import math
from typing import Literal

__all__ = ["KeyedLimiter", "Limiter", "SlidingWindow", "TokenBucket", "retry_after"]

Algorithm = Literal["token_bucket", "sliding_window"]


def retry_after(wait: float) -> str:
    """A Retry-After value: whole seconds, rounded up, at least 1."""
    return str(max(1, math.ceil(wait)))


class Limiter(abc.ABC):
    """One rate-limited stream of requests."""

    @abc.abstractmethod
    def take(self, now: float) -> float:
        """Admit one request: 0.0 if allowed, else seconds to wait."""


class TokenBucket(Limiter):
    """``rate`` tokens per second, holding at most ``burst``."""

    __slots__ = ("_last", "_tokens", "burst", "rate")

    def __init__(self, rate: float, burst: float, now: float = 0.0) -> None:
        if rate <= 0 or burst < 1:
            raise ValueError("token bucket needs rate > 0 and burst >= 1")
        self.rate = rate
        self.burst = burst
        self._tokens = burst
        self._last = now

    def take(self, now: float) -> float:
        elapsed = max(0.0, now - self._last)
        self._tokens = min(self.burst, self._tokens + elapsed * self.rate)
        self._last = max(self._last, now)
        if self._tokens >= 1.0:
            self._tokens -= 1.0
            return 0.0
        return (1.0 - self._tokens) / self.rate


class SlidingWindow(Limiter):
    """At most ``limit`` requests in any ``window`` seconds (approximately)."""

    __slots__ = ("_current", "_previous", "_start", "limit", "window")

    def __init__(self, limit: int, window: float, now: float = 0.0) -> None:
        if limit < 1 or window <= 0:
            raise ValueError("sliding window needs limit >= 1 and window > 0")
        self.limit = limit
        self.window = window
        self._start = math.floor(now / window) * window
        self._current = 0
        self._previous = 0

    def _roll(self, now: float) -> None:
        start = math.floor(now / self.window) * self.window
        if start > self._start:
            gone = round((start - self._start) / self.window)
            self._previous = self._current if gone == 1 else 0
            self._current = 0
            self._start = start

    def _estimate(self, now: float) -> float:
        overlap = 1.0 - (now - self._start) / self.window
        return self._previous * overlap + self._current

    def take(self, now: float) -> float:
        self._roll(now)
        if self._estimate(now) + 1 <= self.limit:
            self._current += 1
            return 0.0
        return self._wait(now)

    def _wait(self, now: float) -> float:
        """Time until the estimate leaves room for one more request."""
        elapsed = now - self._start
        if self._current + 1 <= self.limit and self._previous:
            # The previous window's weight decays linearly to zero.
            excess = self._estimate(now) + 1 - self.limit
            return excess * self.window / self._previous
        # The current window is full by itself: it must become "previous"
        # and decay until current * (1 - t / window) + 1 <= limit.
        until_next = self.window - elapsed
        decay = max(0.0, 1.0 - (self.limit - 1) / self._current) * self.window
        return until_next + decay


class KeyedLimiter:
    """One limiter per key, in an LRU table of at most ``max_keys`` entries."""

    def __init__(
        self,
        algorithm: Algorithm,
        *,
        limit: int,
        period: float,
        burst: int | None = None,
        max_keys: int = 10_000,
    ) -> None:
        if max_keys < 1:
            raise ValueError("max_keys must be at least 1")
        self.algorithm = algorithm
        self.limit = limit
        self.period = period
        self.burst = burst if burst is not None else limit
        self.max_keys = max_keys
        self._table: collections.OrderedDict[str, Limiter] = collections.OrderedDict()
        self._new(0.0)  # validate the parameters now, not on first use
        self.rejected = 0

    def _new(self, now: float) -> Limiter:
        if self.algorithm == "token_bucket":
            return TokenBucket(self.limit / self.period, self.burst, now)
        return SlidingWindow(self.limit, self.period, now)

    def check(self, key: str, now: float) -> float:
        """Admit one request for ``key``: 0.0 or seconds to wait."""
        limiter = self._table.get(key)
        if limiter is None:
            limiter = self._table[key] = self._new(now)
            if len(self._table) > self.max_keys:
                self._table.popitem(last=False)
        else:
            self._table.move_to_end(key)
        wait = limiter.take(now)
        if wait:
            self.rejected += 1
        return wait

    def __len__(self) -> int:
        return len(self._table)
