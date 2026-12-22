# SPDX-License-Identifier: Apache-2.0
"""``maxmemory`` enforcement: sampled, approximate eviction.

Before a command runs, if the dataset's estimated size exceeds
``maxmemory``, keys are evicted until it fits or the policy finds no
candidate. Commands flagged ``denyoom`` are then refused with OOM, as in
Redis; reads and deletes still work so a full server can be drained.

Exact LRU would need a global ordering updated on every access. Like
Redis, we approximate it: each eviction samples ``maxmemory_samples``
keys per database and merges them into a small pool of the best
candidates seen so far (the longest idle, or the soonest to expire for
``volatile-ttl``). The pool persists between evictions, so good
candidates found earlier are not forgotten, and the best pooled key that
still exists is evicted. More samples give a closer approximation at a
higher CPU cost.

``allkeys-*`` policies consider every key; ``volatile-*`` only keys with
a TTL. The random policies pick a random key from the next database in
round-robin order.
"""

from __future__ import annotations

import bisect
from collections.abc import Callable
from typing import Final

from .db import Database, Keyspace

__all__ = ["POLICIES", "Evictor"]

POLICIES: Final = (
    "noeviction",
    "allkeys-lru",
    "volatile-lru",
    "allkeys-random",
    "volatile-random",
    "volatile-ttl",
)
POOL_SIZE: Final = 16


class Evictor:
    """Frees memory according to a policy; see the module docstring."""

    def __init__(
        self, keyspace: Keyspace, on_evict: Callable[[Database, bytes], None]
    ) -> None:
        self.keyspace = keyspace
        self._on_evict = on_evict
        # (score, db index, key), ascending: the best candidate is last.
        self._pool: list[tuple[int, int, bytes]] = []
        self._next_db = 0

    def over_limit(self, maxmemory: int) -> bool:
        return 0 < maxmemory < self.keyspace.used_memory

    def evict(self, maxmemory: int, policy: str, samples: int) -> bool:
        """Evict until under ``maxmemory``; False if that was impossible."""
        while self.over_limit(maxmemory):
            if policy == "noeviction":
                return False
            if policy.endswith("random"):
                victim = self._random_victim(volatile=policy.startswith("volatile"))
            else:
                victim = self._pooled_victim(policy, samples)
            if victim is None:
                return False
            db, key = victim
            db.delete(key)
            self.keyspace.evicted_keys += 1
            self._on_evict(db, key)
        return True

    def _random_victim(self, *, volatile: bool) -> tuple[Database, bytes] | None:
        dbs = self.keyspace.dbs
        for _ in range(len(dbs)):
            db = dbs[self._next_db]
            self._next_db = (self._next_db + 1) % len(dbs)
            table = db.expires if volatile else db.data
            key = table.random_key()
            if key is not None:
                return db, key
        return None

    def _pooled_victim(
        self, policy: str, samples: int
    ) -> tuple[Database, bytes] | None:
        volatile = policy.startswith("volatile")
        for db in self.keyspace.dbs:
            self._fill_pool(db, policy, samples, volatile=volatile)
        while self._pool:
            _, index, key = self._pool.pop()
            db = self.keyspace.dbs[index]
            # The pool may be stale: the key could be gone or have lost its TTL.
            if key in db.data and (not volatile or key in db.expires):
                return db, key
        return None

    def _fill_pool(
        self, db: Database, policy: str, samples: int, *, volatile: bool
    ) -> None:
        now = self.keyspace.now()
        table = db.expires if volatile else db.data
        keys = [k for k, _ in table.sample(samples)]
        pooled = {(i, k) for _, i, k in self._pool}
        for key in keys:
            if (db.index, key) in pooled:
                continue
            if policy == "volatile-ttl":
                when = db.expires.get(key)
                if when is None:
                    continue
                # Sooner expiry is a better victim: invert so higher is better.
                score = -when
            else:
                entry = db.data.get(key)
                if entry is None:
                    continue
                score = now - entry.lru
            if len(self._pool) >= POOL_SIZE:
                if score <= self._pool[0][0]:
                    continue
                self._pool.pop(0)
            bisect.insort(self._pool, (score, db.index, key))
