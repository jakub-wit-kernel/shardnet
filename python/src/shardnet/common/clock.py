# SPDX-License-Identifier: Apache-2.0
"""Monotonic time helpers.

All timeouts in shardnet are measured on the monotonic clock so that wall
clock jumps (NTP steps, manual changes) never fire or delay a timer.
"""

from __future__ import annotations

import time

__all__ = ["Deadline", "monotonic_ms"]


def monotonic_ms() -> int:
    """Milliseconds on the monotonic clock."""
    return time.monotonic_ns() // 1_000_000


class Deadline:
    """A point in monotonic time, created from a relative timeout.

    ``Deadline(None)`` never expires, which lets callers pass an optional
    timeout straight through without special cases.
    """

    __slots__ = ("_at",)

    def __init__(self, timeout: float | None) -> None:
        if timeout is not None and timeout < 0:
            raise ValueError("timeout must be >= 0")
        self._at = None if timeout is None else time.monotonic() + timeout

    @property
    def infinite(self) -> bool:
        return self._at is None

    def remaining(self) -> float | None:
        """Seconds left (never negative), or None for an infinite deadline."""
        if self._at is None:
            return None
        return max(0.0, self._at - time.monotonic())

    def expired(self) -> bool:
        return self._at is not None and time.monotonic() >= self._at

    def __repr__(self) -> str:
        left = self.remaining()
        return "Deadline(inf)" if left is None else f"Deadline({left:.3f}s left)"
