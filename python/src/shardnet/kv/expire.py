# SPDX-License-Identifier: Apache-2.0
"""Active expiry: reclaiming expired keys nobody reads.

Lazy expiry alone never frees a key that is never looked up again. The
cron therefore runs an adaptive cycle, in the spirit of Redis's: for
each database it samples keys that have a TTL, deletes the expired ones,
and keeps sampling while more than a tenth of a sample was expired,
which means the database still holds many stale keys. The whole cycle
stops when its time budget is spent, and the next cycle resumes with
the database after the last one it touched, so a large database cannot
starve the others.

Sampling picks random buckets of the expires table, so the cost per
step is constant whatever the number of keys.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Final

from .db import Keyspace

__all__ = ["ActiveExpirer"]

KEYS_PER_LOOP: Final = 20
# Keep sampling a database while more than this share of a sample expired.
ACCEPTABLE_STALE: Final = 0.10
# Check the clock every this many sampling loops.
_LOOPS_PER_TIME_CHECK: Final = 16


class ActiveExpirer:
    """Runs time-bounded active expiry cycles over a keyspace."""

    def __init__(
        self, keyspace: Keyspace, timer: Callable[[], float] = time.perf_counter
    ) -> None:
        self.keyspace = keyspace
        self._timer = timer
        self._next_db = 0
        self.cycles = 0
        self.time_limit_hits = 0
        self.stale_ratio = 0.0

    def cycle(self, budget: float, effort: int = 1) -> int:
        """Expire keys for at most ``budget`` seconds; returns how many.

        ``effort`` (1-10) samples more keys per loop and tolerates fewer
        stale keys before moving on, trading CPU for memory.
        """
        self.cycles += 1
        per_loop = KEYS_PER_LOOP + KEYS_PER_LOOP // 4 * (effort - 1)
        acceptable = ACCEPTABLE_STALE - 0.01 * (effort - 1)
        deadline = self._timer() + budget
        dbs = self.keyspace.dbs
        expired = loops = sampled_total = expired_total = 0
        now = self.keyspace.clock.now_ms()
        for _ in range(len(dbs)):
            db = dbs[self._next_db]
            self._next_db = (self._next_db + 1) % len(dbs)
            while db.expires:
                loops += 1
                sample = db.expires.sample(per_loop)
                stale = 0
                for key, when in sample:
                    if when <= now and db.expire_if_needed(key):
                        stale += 1
                expired += stale
                sampled_total += len(sample)
                expired_total += stale
                if loops % _LOOPS_PER_TIME_CHECK == 0 and self._timer() > deadline:
                    self.time_limit_hits += 1
                    self._finish(sampled_total, expired_total)
                    return expired
                if not sample or stale <= len(sample) * acceptable:
                    break
        self._finish(sampled_total, expired_total)
        return expired

    def _finish(self, sampled: int, expired: int) -> None:
        if sampled:
            # A running average, like Redis's expired_stale_perc.
            self.stale_ratio = self.stale_ratio * 0.95 + (expired / sampled) * 0.05
