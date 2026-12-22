# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from collections import deque

import pytest

from shardnet.kv.containers import HashValue, SetValue
from shardnet.kv.db import (
    Database,
    Keyspace,
    KeyspaceEvents,
    estimate_memory,
    type_name,
)
from shardnet.kv.resp import ReplyError
from shardnet.kv.zset import ZSet

from .conftest import ManualClock


class Recorder(KeyspaceEvents):
    def __init__(self) -> None:
        self.log: list[tuple[str, int, bytes]] = []

    def before_write(self, db: Database, key: bytes) -> None:
        self.log.append(("before", db.index, key))

    def modified(self, db: Database, key: bytes) -> None:
        self.log.append(("modified", db.index, key))

    def expired(self, db: Database, key: bytes) -> None:
        self.log.append(("expired", db.index, key))

    def flushed(self, db: Database) -> None:
        self.log.append(("flushed", db.index, b""))


def test_set_get_and_type_check(keyspace: Keyspace) -> None:
    db = keyspace.dbs[0]
    db.set(b"s", b"v")
    db.set(b"l", deque([b"a"]))
    assert db.get(b"s", bytes) == b"v"
    assert db.get(b"missing", bytes) is None
    with pytest.raises(ReplyError, match="WRONGTYPE"):
        db.get(b"l", bytes)
    with pytest.raises(ReplyError, match="WRONGTYPE"):
        db.get_for_write(b"s", deque)
    assert (keyspace.hits, keyspace.misses) == (2, 1)


def test_type_names() -> None:
    values = (b"", deque(), HashValue(), SetValue(), ZSet())
    assert [type_name(v) for v in values] == ["string", "list", "hash", "set", "zset"]


def test_lazy_expiry(keyspace: Keyspace, clock: ManualClock) -> None:
    events = Recorder()
    keyspace.events = events
    db = keyspace.dbs[3]
    db.set(b"k", b"v")
    db.set_expire(b"k", clock.ms + 100)
    clock.advance(99)
    assert db.exists(b"k")
    clock.advance(1)
    assert not db.exists(b"k")
    assert len(db) == 0
    assert keyspace.expired_keys == 1
    assert ("expired", 3, b"k") in events.log
    assert db.get_expire(b"k") is None


def test_set_clears_ttl_unless_kept(keyspace: Keyspace, clock: ManualClock) -> None:
    db = keyspace.dbs[0]
    db.set(b"k", b"1")
    db.set_expire(b"k", clock.ms + 1000)
    db.set(b"k", b"2", keep_ttl=True)
    assert db.get_expire(b"k") == clock.ms + 1000
    db.set(b"k", b"3")
    assert db.get_expire(b"k") is None
    assert not db.persist(b"k")


def test_frozen_time_is_consistent(keyspace: Keyspace, clock: ManualClock) -> None:
    db = keyspace.dbs[0]
    db.set(b"k", b"v")
    db.set_expire(b"k", clock.ms + 10)
    keyspace.freeze_time()
    clock.advance(50)
    assert db.exists(b"k")
    keyspace.unfreeze_time()
    assert not db.exists(b"k")


def test_events_fire_before_and_after_writes(keyspace: Keyspace) -> None:
    events = Recorder()
    keyspace.events = events
    db = keyspace.dbs[1]
    db.set(b"a", b"1")
    db.delete(b"a")
    assert not db.delete(b"a")
    db.set(b"b", b"1")
    db.flush()
    assert events.log == [
        ("before", 1, b"a"),
        ("modified", 1, b"a"),
        ("before", 1, b"a"),
        ("modified", 1, b"a"),
        ("before", 1, b"b"),
        ("modified", 1, b"b"),
        ("flushed", 1, b""),
    ]


def test_memory_accounting_tracks_changes(keyspace: Keyspace) -> None:
    db = keyspace.dbs[0]
    db.set(b"k", b"x" * 1000)
    keyspace.settle()
    first = keyspace.used_memory
    assert first == estimate_memory(b"k", b"x" * 1000)
    items = deque([b"y" * 100] * 50)
    db.set(b"l", items)
    keyspace.settle()
    assert keyspace.used_memory > first + 50 * 100
    items.extend([b"y" * 100] * 50)
    db.modified(b"l")
    keyspace.settle()
    assert keyspace.used_memory > first + 100 * 100
    db.delete(b"l")
    keyspace.settle()
    assert keyspace.used_memory == first
    keyspace.flush_all()
    assert keyspace.used_memory == 0


def test_estimate_grows_with_size() -> None:
    small = estimate_memory(b"k", HashValue([(b"f", b"v")]))
    large = estimate_memory(
        b"k", HashValue((b"f%d" % i, b"v" * 10) for i in range(100))
    )
    assert large > 50 * small
    zs = ZSet()
    zs.set(b"m", 1.0)
    assert estimate_memory(b"k", zs) > estimate_memory(b"k", SetValue([b"m"]))
    assert estimate_memory(b"k", SetValue()) < estimate_memory(b"k", SetValue([b"m"]))


def test_random_key_skips_expired(keyspace: Keyspace, clock: ManualClock) -> None:
    db = keyspace.dbs[0]
    assert db.random_key() is None
    for i in range(20):
        db.set(b"gone%d" % i, b"v")
        db.set_expire(b"gone%d" % i, clock.ms + 5)
    db.set(b"live", b"v")
    clock.advance(10)
    assert db.random_key() == b"live"


def test_delete_if_empty(keyspace: Keyspace) -> None:
    db = keyspace.dbs[0]
    s = SetValue([b"a"])
    db.set(b"s", s)
    db.delete_if_empty(b"s", s)
    assert db.exists(b"s")
    s.clear()
    db.delete_if_empty(b"s", s)
    assert not db.exists(b"s")
    assert keyspace.key_count() == 0
