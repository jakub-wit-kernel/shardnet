# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import random

import pytest

from shardnet.kv.table import ScanTable


def full_scan(table: ScanTable[int], between: object = None) -> list[bytes]:
    seen: list[bytes] = []
    cursor = 0
    while True:
        cursor = table.scan(cursor, lambda k, _v: seen.append(k))
        if callable(between):
            between()
        if cursor == 0:
            return seen


def test_mapping_operations_match_a_dict() -> None:
    rng = random.Random(1)
    table: ScanTable[int] = ScanTable(rng)
    model: dict[bytes, int] = {}
    for i in range(20000):
        key = b"k%d" % rng.randrange(3000)
        op = rng.random()
        if op < 0.55:
            table[key] = i
            model[key] = i
        elif op < 0.9:
            assert table.pop(key) == model.pop(key, None)
        else:
            assert table.get(key) == model.get(key)
            assert (key in table) == (key in model)
        assert len(table) == len(model)
    assert sorted(table.items()) == sorted(model.items())
    assert sorted(table.keys()) == sorted(model)


def test_grows_and_shrinks() -> None:
    table: ScanTable[int] = ScanTable()
    for i in range(1000):
        table[b"%d" % i] = i
    table.rehash_for(1.0)
    assert table.bucket_count >= 1000
    for i in range(995):
        del table[b"%d" % i]
    table.rehash_for(1.0)
    assert not table.is_rehashing
    assert table.bucket_count <= 64
    assert sorted(table.keys()) == [b"%d" % i for i in range(995, 1000)]


def test_lookups_work_mid_rehash() -> None:
    table: ScanTable[int] = ScanTable()
    for i in range(5):
        table[b"%d" % i] = i
    assert table.is_rehashing
    for i in range(5):
        assert table[b"%d" % i] == i
    with pytest.raises(KeyError):
        table[b"missing"]
    with pytest.raises(KeyError):
        del table[b"missing"]
    assert table.get(b"missing", -1) == -1


def test_scan_returns_every_key_exactly_once_without_resizes() -> None:
    table: ScanTable[int] = ScanTable()
    for i in range(500):
        table[b"%d" % i] = i
    table.rehash_for(1.0)
    seen = full_scan(table)
    assert sorted(seen) == sorted(table.keys())
    assert len(seen) == len(set(seen))


def test_scan_survives_growth_during_iteration() -> None:
    table: ScanTable[int] = ScanTable(random.Random(5))
    for i in range(100):
        table[b"base%d" % i] = i
    pending = [b"new%d" % i for i in range(3000)]

    def grow() -> None:
        # Bounded: a table that outgrows the scan forever never finishes.
        for _ in range(20):
            if pending:
                table[pending.pop()] = 0

    seen = set(full_scan(table, grow))
    assert {b"base%d" % i for i in range(100)} <= seen


def test_scan_survives_shrinking_during_iteration() -> None:
    table: ScanTable[int] = ScanTable(random.Random(6))
    for i in range(2000):
        table[b"gone%d" % i] = i
    for i in range(50):
        table[b"keep%d" % i] = i
    doomed = [b"gone%d" % i for i in range(2000)]

    def shrink() -> None:
        for _ in range(100):
            if doomed:
                del table[doomed.pop()]

    seen = set(full_scan(table, shrink))
    assert {b"keep%d" % i for i in range(50)} <= seen


def test_scan_of_empty_table() -> None:
    assert full_scan(ScanTable()) == []


def test_random_key_and_sample() -> None:
    table: ScanTable[int] = ScanTable(random.Random(9))
    assert table.random_key() is None
    assert table.sample(5) == []
    for i in range(300):
        table[b"%d" % i] = i
    keys = {table.random_key() for _ in range(500)}
    assert len(keys) > 100
    assert keys <= set(table.keys())
    sample = table.sample(16)
    assert len(sample) == 16
    assert len({k for k, _ in sample}) == 16
    assert all(table[k] == v for k, v in sample)


def test_sample_mid_rehash_and_small_tables() -> None:
    table: ScanTable[int] = ScanTable(random.Random(2))
    for i in range(5):
        table[b"%d" % i] = i
    assert table.is_rehashing
    sample = table.sample(100)
    assert sorted(k for k, _ in sample) == sorted(table.keys())


def test_clear() -> None:
    table: ScanTable[int] = ScanTable()
    table[b"a"] = 1
    table.clear()
    assert len(table) == 0
    assert not table
    assert b"a" not in table


def test_load_factor_keeps_small_tables_in_one_bucket() -> None:
    table: ScanTable[int] = ScanTable(load=16)
    for i in range(16):
        table[b"%d" % i] = i
    assert table.bucket_count == 1
    table[b"more"] = 0
    table.rehash_for(1.0)
    assert table.bucket_count == 2
    for i in range(16):
        del table[b"%d" % i]
    table.rehash_for(1.0)
    assert table.bucket_count == 1
    assert full_scan(table) == [b"more"]
    with pytest.raises(ValueError, match="load factor"):
        ScanTable(load=0)


def test_peek_is_bounded() -> None:
    table: ScanTable[int] = ScanTable()
    assert table.peek(3) == []
    for i in range(10):
        table[b"%d" % i] = i
    peeked = table.peek(3)
    assert len(peeked) == 3
    assert all(table[k] == v for k, v in peeked)
    assert len(table.peek(100)) == 10
