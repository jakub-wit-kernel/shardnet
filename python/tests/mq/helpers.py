# SPDX-License-Identifier: Apache-2.0
"""Helpers shared by the mq tests."""

from __future__ import annotations

import asyncio
from collections.abc import Callable


class FakeClock:
    """A millisecond clock that only moves when a test says so."""

    def __init__(self, now: int = 1_000_000) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


async def wait_for(
    predicate: Callable[[], bool], within: float = 5.0, interval: float = 0.005
) -> None:
    """Poll ``predicate`` until it holds, failing after ``within`` seconds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError("condition not reached before the deadline")
        await asyncio.sleep(interval)
