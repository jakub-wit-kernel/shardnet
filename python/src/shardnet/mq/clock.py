# SPDX-License-Identifier: Apache-2.0
"""Injectable clocks.

Storage and group membership take a ``Clock`` (a callable returning
milliseconds) instead of reading the time themselves, so tests can drive
segment ageing, retention and session expiry deterministically. Record
timestamps and retention use wall-clock time like the records do;
timeouts use the monotonic clock so a wall-clock step cannot fire them.
"""

from __future__ import annotations

import time
from collections.abc import Callable

from shardnet.common.clock import monotonic_ms

__all__ = ["Clock", "monotonic_ms", "wall_ms"]

Clock = Callable[[], int]


def wall_ms() -> int:
    """Milliseconds since the Unix epoch."""
    return time.time_ns() // 1_000_000
