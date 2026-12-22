# SPDX-License-Identifier: Apache-2.0
"""The keyspace: numbered databases of typed values with expiry.

There is one Python type per Redis type: ``bytes`` (string), ``deque``
(list), :class:`~shardnet.kv.containers.HashValue` (hash),
:class:`~shardnet.kv.containers.SetValue` (set) and
:class:`~shardnet.kv.zset.ZSet` (sorted set). Each key maps to an
:class:`Entry` that adds the bookkeeping eviction needs: a last-access
time for approximate LRU and the entry's estimated memory.

Expiry times live in a second table per database, keyed like the data,
holding absolute Unix milliseconds. Keys expire lazily: every lookup
checks the expiry first and deletes a key whose time has passed, so an
expired key is never visible even if active expiry has not reached it.

Every mutation is reported to :class:`KeyspaceEvents`. The server uses
those hooks to invalidate WATCHed keys, wake blocked clients, propagate
expirations to the append-only file and let a background save copy a
key out before it changes. Keeping the hooks here, instead of in each
command, means no command can forget them.

Memory is estimated per entry, sampling at most a few elements of a
container (as Redis's MEMORY USAGE does), and the total is kept up to
date incrementally: :meth:`Keyspace.settle` re-estimates only the keys
touched by the last command.
"""

from __future__ import annotations

import itertools
import random
import sys
import time
from collections import deque
from collections.abc import Iterable, Sized
from typing import Any, Final, Protocol, TypeVar

from .containers import HashValue, SetValue
from .errors import WRONGTYPE
from .resp import ReplyError
from .table import ScanTable
from .zset import ZSet

__all__ = [
    "Clock",
    "Database",
    "Entry",
    "Keyspace",
    "KeyspaceEvents",
    "SystemClock",
    "Value",
    "estimate_memory",
    "type_name",
]

Value = bytes | deque[bytes] | HashValue | SetValue | ZSet
T = TypeVar("T")

_TYPE_NAMES: Final[dict[type[Any], str]] = {
    bytes: "string",
    deque: "list",
    HashValue: "hash",
    SetValue: "set",
    ZSet: "zset",
}


def type_name(value: Value) -> str:
    """The Redis type name reported by TYPE and used by SCAN TYPE."""
    return _TYPE_NAMES[type(value)]


class Clock(Protocol):
    """Wall-clock milliseconds; injectable so tests never sleep."""

    def now_ms(self) -> int: ...


class SystemClock:
    """The real clock: Unix time in milliseconds."""

    def now_ms(self) -> int:
        return time.time_ns() // 1_000_000


class Entry:
    """A value plus its last-access time and estimated memory."""

    __slots__ = ("lru", "mem", "value")

    def __init__(self, value: Value, lru: int) -> None:
        self.value: Value = value
        self.lru = lru
        self.mem = 0


_BYTES: Final = sys.getsizeof(b"")
_ENTRY: Final = sys.getsizeof(Entry(b"", 0))
_FLOAT: Final = sys.getsizeof(0.0)
_POINTER: Final = 8
# A hash table slot: hash, key and value pointers.
_SLOT: Final = 3 * _POINTER
# A skip list node at the average height of 4/3 levels.
_SKIPNODE: Final = 96 + 2 * _POINTER
_SAMPLES: Final = 5


def _avg_len(items: Iterable[Sized]) -> float:
    sample = list(itertools.islice(items, _SAMPLES))
    return sum(len(x) for x in sample) / len(sample) if sample else 0.0


def estimate_memory(key: bytes, value: Value) -> int:
    """Approximate bytes used by ``key`` and ``value``, sampling containers."""
    base = _BYTES + len(key) + _ENTRY + _SLOT
    if isinstance(value, bytes):
        return base + _BYTES + len(value)
    n = len(value)
    if n == 0:
        return base
    if isinstance(value, deque):
        per = _POINTER + _BYTES + _avg_len(value)
    elif isinstance(value, HashValue):
        sample = value.peek(_SAMPLES)
        per = (
            _SLOT
            + 2 * _BYTES
            + _avg_len(f for f, _ in sample)
            + _avg_len(v for _, v in sample)
        )
    elif isinstance(value, SetValue):
        per = _SLOT + _BYTES + _avg_len(m for m, _ in value.peek(_SAMPLES))
    else:
        sample_z = value.scores.peek(_SAMPLES)
        per = _SLOT + _BYTES + _FLOAT + _SKIPNODE + _avg_len(m for m, _ in sample_z)
    return base + int(n * per)


class KeyspaceEvents:
    """Hooks the server installs; the defaults do nothing."""

    def before_write(self, db: Database, key: bytes) -> None:
        """``key`` is about to change or disappear (snapshot copy-out)."""

    def modified(self, db: Database, key: bytes) -> None:
        """``key`` changed (WATCH invalidation, blocked-client wakeup)."""

    def expired(self, db: Database, key: bytes) -> None:
        """``key`` was removed because its TTL passed."""

    def flushed(self, db: Database) -> None:
        """Every key of ``db`` is about to be removed (or swapped away)."""

    def swapped(self, a: Database, b: Database) -> None:
        """``a`` and ``b`` just exchanged their contents (SWAPDB)."""


class Database:
    """One numbered database (SELECT n)."""

    def __init__(self, keyspace: Keyspace, index: int) -> None:
        self.ks = keyspace
        self.index = index
        self.data: ScanTable[Entry] = ScanTable(keyspace.rng)
        self.expires: ScanTable[int] = ScanTable(keyspace.rng)

    def __len__(self) -> int:
        return len(self.data)

    def __repr__(self) -> str:
        return f"Database({self.index}, keys={len(self.data)})"

    # -- expiry -----------------------------------------------------------

    def is_expired(self, key: bytes) -> bool:
        when = self.expires.get(key)
        return when is not None and when <= self.ks.now()

    def expire_if_needed(self, key: bytes) -> bool:
        """Delete ``key`` if its TTL passed; True if it did."""
        if not self.is_expired(key):
            return False
        self.ks.events.before_write(self, key)
        self._remove(key)
        self.ks.expired_keys += 1
        self.ks.events.expired(self, key)
        return True

    def get_expire(self, key: bytes) -> int | None:
        """Absolute expiry in Unix ms, or None for a persistent key."""
        return self.expires.get(key)

    def set_expire(self, key: bytes, when_ms: int) -> None:
        self.ks.events.before_write(self, key)
        self.expires[key] = when_ms
        self.modified(key)

    def persist(self, key: bytes) -> bool:
        if key not in self.expires:
            return False
        self.ks.events.before_write(self, key)
        self.expires.pop(key)
        self.modified(key)
        return True

    # -- reads ------------------------------------------------------------

    def lookup(self, key: bytes, *, touch: bool = True) -> Entry | None:
        """The live entry for ``key``, updating its access time."""
        if self.expire_if_needed(key):
            return None
        entry = self.data.get(key)
        if entry is not None and touch:
            entry.lru = self.ks.now()
        return entry

    def get(self, key: bytes, kind: type[T]) -> T | None:
        """The value if it exists, raising WRONGTYPE if it is not a ``kind``.

        Counts keyspace hits and misses for INFO.
        """
        entry = self.lookup(key)
        if entry is None:
            self.ks.misses += 1
            return None
        self.ks.hits += 1
        if not isinstance(entry.value, kind):
            raise ReplyError(WRONGTYPE)
        return entry.value

    def exists(self, key: bytes) -> bool:
        return self.lookup(key, touch=False) is not None

    # -- writes -----------------------------------------------------------

    def get_for_write(self, key: bytes, kind: type[T]) -> T | None:
        """Like :meth:`get`, but announces the coming write first."""
        entry = self.lookup(key)
        if entry is None:
            return None
        if not isinstance(entry.value, kind):
            raise ReplyError(WRONGTYPE)
        self.ks.events.before_write(self, key)
        return entry.value

    def set(self, key: bytes, value: Value, *, keep_ttl: bool = False) -> None:
        """Bind ``key`` to ``value``, clearing any TTL unless ``keep_ttl``."""
        self.expire_if_needed(key)
        self.ks.events.before_write(self, key)
        entry = self.data.get(key)
        if entry is None:
            entry = Entry(value, self.ks.now())
            self.data[key] = entry
        else:
            entry.value = value
            entry.lru = self.ks.now()
        if not keep_ttl:
            self.expires.pop(key)
        self.modified(key)

    def delete(self, key: bytes) -> bool:
        if self.lookup(key, touch=False) is None:
            return False
        self.ks.events.before_write(self, key)
        self._remove(key)
        self.modified(key)
        return True

    def delete_if_empty(self, key: bytes, value: Value) -> None:
        """Remove a container key whose last element was just removed."""
        if not value:
            self.delete(key)

    def _remove(self, key: bytes) -> None:
        entry = self.data.pop(key)
        self.expires.pop(key)
        if entry is not None:
            self.ks.used_memory -= entry.mem
        self.ks.forget(self, key)

    def modified(self, key: bytes) -> None:
        """Record a change: bump the dirty counter, fire the hook, re-estimate."""
        self.ks.dirty += 1
        self.ks.touch(self, key)
        self.ks.events.modified(self, key)

    def flush(self) -> int:
        """Remove every key; returns how many there were."""
        count = len(self.data)
        self.ks.events.flushed(self)
        self.ks.used_memory -= sum(e.mem for e in self.data.values())
        self.ks.forget_db(self)
        self.data.clear()
        self.expires.clear()
        self.ks.dirty += count
        return count

    def random_key(self) -> bytes | None:
        """A random live key; expired picks are deleted and retried."""
        for _ in range(100):
            key = self.data.random_key()
            if key is None or not self.expire_if_needed(key):
                return key
        # Everything sampled was expired: report one anyway, as Redis does,
        # rather than spinning on a keyspace that active expiry will clear.
        return self.data.random_key()


class Keyspace:
    """All databases plus the state shared between them."""

    def __init__(
        self,
        databases: int = 16,
        *,
        clock: Clock | None = None,
        rng: random.Random | None = None,
        events: KeyspaceEvents | None = None,
    ) -> None:
        self.clock: Clock = clock if clock is not None else SystemClock()
        # Bucket choice for sampling needs speed, not unpredictability.
        self.rng = rng if rng is not None else random.Random()  # noqa: S311
        self.events = events if events is not None else KeyspaceEvents()
        self.dbs = [Database(self, i) for i in range(databases)]
        self.used_memory = 0
        self.dirty = 0
        self.expired_keys = 0
        self.evicted_keys = 0
        self.hits = 0
        self.misses = 0
        self._now: int | None = None
        self._frozen = 0
        self._touched: dict[tuple[int, bytes], Database] = {}

    def now(self) -> int:
        """Current time in ms, frozen for the duration of a command."""
        return self._now if self._now is not None else self.clock.now_ms()

    def freeze_time(self) -> None:
        """Pin :meth:`now` so one command sees one consistent instant.

        Nests: the commands inside EXEC share the instant EXEC froze.
        """
        if self._frozen == 0:
            self._now = self.clock.now_ms()
        self._frozen += 1

    def unfreeze_time(self) -> None:
        self._frozen -= 1
        if self._frozen == 0:
            self._now = None

    def touch(self, db: Database, key: bytes) -> None:
        self._touched[(db.index, key)] = db

    def forget(self, db: Database, key: bytes) -> None:
        self._touched.pop((db.index, key), None)

    def forget_db(self, db: Database) -> None:
        for k in [k for k in self._touched if k[0] == db.index]:
            del self._touched[k]

    def settle(self) -> None:
        """Re-estimate the memory of every key changed since the last call."""
        for (_, key), db in self._touched.items():
            entry = db.data.get(key)
            if entry is not None:
                mem = estimate_memory(key, entry.value)
                self.used_memory += mem - entry.mem
                entry.mem = mem
        self._touched.clear()

    def swap(self, a: Database, b: Database) -> None:
        """Exchange the contents of two databases, TTLs included."""
        self.events.flushed(a)
        self.events.flushed(b)
        # Pending re-estimates are keyed by database index: apply them first.
        self.settle()
        a.data, b.data = b.data, a.data
        a.expires, b.expires = b.expires, a.expires
        self.dirty += 1
        self.events.swapped(a, b)

    def key_count(self) -> int:
        return sum(len(db) for db in self.dbs)

    def flush_all(self) -> int:
        return sum(db.flush() for db in self.dbs)
