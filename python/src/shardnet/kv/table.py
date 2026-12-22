# SPDX-License-Identifier: Apache-2.0
"""A hash table with resize-stable SCAN cursors and random sampling.

A plain ``dict`` cannot support SCAN: it has no stable notion of position,
so a cursor is invalidated by any resize. This table keeps its own
power-of-two bucket array (each bucket a small dict, or None when empty)
and exposes exactly what the server needs on top of mapping operations:

* :meth:`ScanTable.scan` visits one bucket per call and returns a cursor
  built by incrementing the *reversed* bucket index. Growing or shrinking
  the table only adds or drops low-order mask bits, and because the
  cursor advances in reversed-bit order every bucket of the old table maps
  to buckets the cursor has not yet passed. So an element present for the
  whole iteration is returned at least once, possibly more than once,
  across any number of resizes: the SCAN guarantee.
* Resizing is incremental. A resize allocates the new array and then
  moves a few buckets on every write (and on :meth:`rehash_for`, called
  from the server's cron), so a million-key table never stalls the event
  loop. A key lives in the old array while its old bucket is unmigrated
  and in the new one afterwards, which keeps lookups to a single probe.
* :meth:`random_key` and :meth:`sample` pick random buckets, the
  primitive behind RANDOMKEY, approximate-LRU eviction and active expiry.

Lookups cost one dict probe whatever the bucket size, so the load factor
only sets the SCAN granularity (entries returned per bucket) and memory
overhead. The keyspace uses 1, like Redis; hash and set values use a
higher one so a small hash is a single small dict, not dozens.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Iterator
from typing import Final, Generic, TypeVar, overload

__all__ = ["ScanTable"]

V = TypeVar("V")
D = TypeVar("D")

_MIN_SIZE: Final = 4
# Container tables share one generator; seeding a Random per hash or set
# would cost more than the container itself.
_SHARED_RNG: Final = random.Random()  # noqa: S311
_MASK64: Final = (1 << 64) - 1
_REV8: Final = bytes(int(f"{i:08b}"[::-1], 2) for i in range(256))


def _rev64(v: int) -> int:
    return int.from_bytes(v.to_bytes(8, "little").translate(_REV8), "big")


def _next_cursor(v: int, mask: int) -> int:
    """Increment the bits of ``v`` above ``mask`` in reversed-bit order."""
    v |= ~mask & _MASK64
    return _rev64((_rev64(v) + 1) & _MASK64)


def _size_for(n: int, minimum: int) -> int:
    size = minimum
    while size < n:
        size <<= 1
    return size


class ScanTable(Generic[V]):
    """A ``bytes``-keyed mapping with SCAN, random keys and sampling."""

    __slots__ = ("_len", "_load", "_min", "_new", "_old", "_rehash_idx", "_rng")

    def __init__(self, rng: random.Random | None = None, *, load: int = 1) -> None:
        if load < 1:
            raise ValueError("load factor must be at least 1")
        self._rng = rng if rng is not None else _SHARED_RNG
        self._load = load
        self._min = 1 if load > 1 else _MIN_SIZE
        self._old: list[dict[bytes, V] | None] = [None] * self._min
        # While rehashing, _new is the target array and buckets of _old
        # below _rehash_idx have been moved into it.
        self._new: list[dict[bytes, V] | None] | None = None
        self._rehash_idx = 0
        self._len = 0

    def __len__(self) -> int:
        return self._len

    def __bool__(self) -> bool:
        return self._len > 0

    @property
    def is_rehashing(self) -> bool:
        return self._new is not None

    @property
    def bucket_count(self) -> int:
        """Buckets in the table being filled (the new one while rehashing)."""
        return len(self._new if self._new is not None else self._old)

    def _home(self, key: bytes) -> tuple[list[dict[bytes, V] | None], int]:
        h = hash(key)
        idx = h & (len(self._old) - 1)
        if self._new is not None and idx < self._rehash_idx:
            return self._new, h & (len(self._new) - 1)
        return self._old, idx

    @overload
    def get(self, key: bytes) -> V | None: ...

    @overload
    def get(self, key: bytes, default: D) -> V | D: ...

    def get(self, key: bytes, default: object = None) -> object:
        table, idx = self._home(key)
        bucket = table[idx]
        if bucket is None:
            return default
        return bucket.get(key, default)

    def __contains__(self, key: bytes) -> bool:
        table, idx = self._home(key)
        bucket = table[idx]
        return bucket is not None and key in bucket

    def __getitem__(self, key: bytes) -> V:
        table, idx = self._home(key)
        bucket = table[idx]
        if bucket is None:
            raise KeyError(key)
        return bucket[key]

    def __setitem__(self, key: bytes, value: V) -> None:
        if self._new is not None:
            self._rehash(1)
        table, idx = self._home(key)
        bucket = table[idx]
        if bucket is None:
            table[idx] = {key: value}
        elif key in bucket:
            bucket[key] = value
            return
        else:
            bucket[key] = value
        self._len += 1
        self._check_size()

    @overload
    def pop(self, key: bytes) -> V | None: ...

    @overload
    def pop(self, key: bytes, default: D) -> V | D: ...

    def pop(self, key: bytes, default: object = None) -> object:
        if self._new is not None:
            self._rehash(1)
        table, idx = self._home(key)
        bucket = table[idx]
        if bucket is None or key not in bucket:
            return default
        value = bucket.pop(key)
        if not bucket:
            table[idx] = None
        self._len -= 1
        self._check_size()
        return value

    def __delitem__(self, key: bytes) -> None:
        if key not in self:
            raise KeyError(key)
        self.pop(key)

    def clear(self) -> None:
        self._old = [None] * self._min
        self._new = None
        self._rehash_idx = 0
        self._len = 0

    def _buckets(self) -> list[dict[bytes, V]]:
        out = [b for b in self._old[self._rehash_idx :] if b is not None]
        if self._new is not None:
            out.extend(b for b in self._new if b is not None)
        return out

    def __iter__(self) -> Iterator[bytes]:
        """Iterate over a snapshot of the keys, so the loop body may write."""
        return iter(self.keys())

    def keys(self) -> list[bytes]:
        """A snapshot of the keys, safe to hold while the table changes."""
        return [k for b in self._buckets() for k in b]

    def peek(self, count: int) -> list[tuple[bytes, V]]:
        """Up to ``count`` entries from the first buckets: cheap, not random."""
        out: list[tuple[bytes, V]] = []
        for table in (self._old, self._new):
            for bucket in table or ():
                if bucket is not None:
                    out.extend(bucket.items())
                    if len(out) >= count:
                        return out[:count]
        return out

    def values(self) -> list[V]:
        """A snapshot of the values, safe to hold while the table changes."""
        return [v for b in self._buckets() for v in b.values()]

    def items(self) -> list[tuple[bytes, V]]:
        """A snapshot of the items, safe to hold while the table changes."""
        return [kv for b in self._buckets() for kv in b.items()]

    def _check_size(self) -> None:
        # Grow past the load factor, shrink below 1/8 of it; one at a time.
        if self._new is not None:
            return
        capacity = len(self._old) * self._load
        if self._len > capacity:
            self._start_resize(self._len * 2 // self._load)
        elif len(self._old) > self._min and self._len * 8 < capacity:
            self._start_resize(self._len // self._load)

    def _start_resize(self, target: int) -> None:
        size = _size_for(target, self._min)
        if size == len(self._old):
            return
        self._new = [None] * size
        self._rehash_idx = 0

    def _rehash(self, steps: int) -> bool:
        """Move up to ``steps`` non-empty buckets; True when work remains."""
        new = self._new
        if new is None:
            return False
        old, mask = self._old, len(new) - 1
        empty_visits = steps * 10
        while steps > 0 and self._rehash_idx < len(old):
            bucket = old[self._rehash_idx]
            if bucket is None:
                self._rehash_idx += 1
                empty_visits -= 1
                if empty_visits == 0:
                    break
                continue
            for key, value in bucket.items():
                idx = hash(key) & mask
                target = new[idx]
                if target is None:
                    new[idx] = {key: value}
                else:
                    target[key] = value
            old[self._rehash_idx] = None
            self._rehash_idx += 1
            steps -= 1
        if self._rehash_idx >= len(old):
            self._old, self._new, self._rehash_idx = new, None, 0
            # The size may have drifted past a threshold while moving.
            self._check_size()
            return self._new is not None
        return True

    def rehash_for(self, seconds: float) -> None:
        """Advance an in-progress resize for at most ``seconds``."""
        deadline = time.perf_counter() + seconds
        while self._rehash(100) and time.perf_counter() < deadline:
            pass

    def scan(self, cursor: int, emit: Callable[[bytes, V], None]) -> int:
        """Emit the entries of the bucket at ``cursor``; return the next cursor.

        A returned cursor of 0 means the iteration is complete.
        """
        cursor &= _MASK64
        if self._new is None:
            mask = len(self._old) - 1
            self._emit_bucket(self._old[cursor & mask], emit)
            return _next_cursor(cursor, mask)
        small, large = self._old, self._new
        if len(small) > len(large):
            small, large = large, small
        m_small, m_large = len(small) - 1, len(large) - 1
        self._emit_bucket(small[cursor & m_small], emit)
        # Then every bucket of the larger array that the smaller bucket
        # expands into.
        while True:
            self._emit_bucket(large[cursor & m_large], emit)
            cursor = _next_cursor(cursor, m_large)
            if not cursor & (m_small ^ m_large):
                return cursor

    @staticmethod
    def _emit_bucket(
        bucket: dict[bytes, V] | None, emit: Callable[[bytes, V], None]
    ) -> None:
        if bucket is not None:
            # Copy first: emit may delete expired keys from this bucket.
            for key, value in list(bucket.items()):
                emit(key, value)

    def _random_bucket(self) -> dict[bytes, V]:
        old, new = self._old, self._new
        while True:
            if new is None:
                bucket = old[self._rng.randrange(len(old))]
            else:
                # Unmigrated old buckets and the new array, never moved ones.
                span = len(old) - self._rehash_idx
                i = self._rng.randrange(span + len(new))
                bucket = old[self._rehash_idx + i] if i < span else new[i - span]
            if bucket is not None:
                return bucket

    def random_key(self) -> bytes | None:
        """A random key (bucket-biased, like Redis), or None if empty."""
        if self._len == 0:
            return None
        bucket = self._random_bucket()
        keys = list(bucket)
        return keys[self._rng.randrange(len(keys))]

    def sample(self, count: int) -> list[tuple[bytes, V]]:
        """Up to ``count`` entries from consecutive buckets at a random start.

        Cheap rather than uniform, which is all eviction and active expiry
        need; the walk is bounded so a sparse table cannot stall it.
        """
        if self._len == 0 or count <= 0:
            return []
        tables = [t for t in (self._old, self._new) if t is not None]
        out: list[tuple[bytes, V]] = []
        widest = max(len(t) for t in tables)
        start = self._rng.randrange(widest)
        for offset in range(min(count * 10, widest)):
            for t in tables:
                # Past its own size a smaller array would wrap and repeat.
                if offset >= len(t):
                    continue
                bucket = t[(start + offset) & (len(t) - 1)]
                if bucket is not None:
                    out.extend(bucket.items())
            if len(out) >= count:
                break
        return out[:count]
