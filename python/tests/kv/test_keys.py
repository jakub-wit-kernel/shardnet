# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from collections import deque

import pytest

from shardnet.kv.resp import NULL_ARRAY
from shardnet.kv.zset import ZSet

from .conftest import Harness, ManualClock


def test_del_unlink_exists(h: Harness) -> None:
    h("MSET", "a", "1", "b", "2", "c", "3")
    assert h("EXISTS", "a", "a", "nope") == 2
    assert h("DEL", "a", "nope") == 1
    assert h("UNLINK", "b", "c") == 2
    assert h("EXISTS", "a", "b", "c") == 0
    assert h("TOUCH", "a") == 0


def test_type(h: Harness) -> None:
    db = h.session.db
    db.set(b"s", b"x")
    db.set(b"l", deque([b"x"]))
    db.set(b"z", ZSet())
    assert [h("TYPE", k) for k in ("s", "l", "z", "nope")] == [
        b"string",
        b"list",
        b"zset",
        b"none",
    ]


def test_expire_ttl_persist(h: Harness, clock: ManualClock) -> None:
    h("SET", "k", "v")
    assert h("TTL", "k") == -1
    assert h("TTL", "missing") == -2
    assert h("EXPIRE", "missing", "10") == 0
    assert h("EXPIRE", "k", "10") == 1
    assert h("TTL", "k") == 10
    assert h("PTTL", "k") == 10_000
    clock.advance(400)
    assert h("TTL", "k") == 10
    clock.advance(200)
    assert h("TTL", "k") == 9
    assert h("PERSIST", "k") == 1
    assert h("PERSIST", "k") == 0
    assert h("PERSIST", "missing") == 0
    assert h("TTL", "k") == -1


def test_pexpire_expireat_and_expiretime(h: Harness, clock: ManualClock) -> None:
    h("SET", "k", "v")
    assert h("PEXPIRE", "k", "1500") == 1
    assert h("PEXPIRETIME", "k") == clock.ms + 1500
    at = clock.ms // 1000 + 100
    assert h("EXPIREAT", "k", at) == 1
    assert h("EXPIRETIME", "k") == at
    assert h("PEXPIREAT", "k", clock.ms + 5) == 1
    assert h("PEXPIRETIME", "k") == clock.ms + 5
    assert h("EXPIRETIME", "missing") == -2
    h("SET", "p", "v")
    assert h("EXPIRETIME", "p") == -1


def test_expire_in_the_past_deletes(h: Harness, clock: ManualClock) -> None:
    logged: list[list[bytes]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    h("SET", "a", "v")
    h("SET", "b", "v")
    assert h("EXPIRE", "a", "-1") == 1
    assert h("EXPIREAT", "b", "1") == 1
    assert h("EXISTS", "a", "b") == 0
    assert logged[-2:] == [[b"DEL", b"a"], [b"DEL", b"b"]]
    h("SET", "c", "v")
    h("EXPIRE", "c", "10")
    assert logged[-1] == [b"PEXPIREAT", b"c", b"%d" % (clock.ms + 10_000)]


@pytest.mark.parametrize(
    ("initial", "args", "result", "ttl"),
    [
        (None, ("NX",), 1, 10),
        (100, ("NX",), 0, 100),
        (None, ("XX",), 0, -1),
        (100, ("XX",), 1, 10),
        (5, ("GT",), 1, 10),
        (100, ("GT",), 0, 100),
        (None, ("GT",), 0, -1),
        (100, ("LT",), 1, 10),
        (5, ("LT",), 0, 5),
        (None, ("LT",), 1, 10),
        (5, ("XX", "GT"), 1, 10),
    ],
)
def test_expire_conditions(
    h: Harness, initial: int | None, args: tuple[str, ...], result: int, ttl: int
) -> None:
    h("SET", "k", "v")
    if initial is not None:
        h("EXPIRE", "k", initial)
    assert h("EXPIRE", "k", "10", *args) == result
    assert h("TTL", "k") == ttl


def test_expire_errors(h: Harness) -> None:
    h("SET", "k", "v")
    assert h.err("EXPIRE", "k", "10", "NX", "XX") == (
        "ERR NX and XX, GT or LT options at the same time are not compatible"
    )
    assert h.err("EXPIRE", "k", "10", "GT", "LT") == (
        "ERR GT and LT options at the same time are not compatible"
    )
    assert h.err("EXPIRE", "k", "10", "FOO") == "ERR Unsupported option FOO"
    assert h.err("EXPIRE", "k", "x") == "ERR value is not an integer or out of range"
    assert h.err("EXPIRE", "k", str(2**62)) == (
        "ERR invalid expire time in 'expire' command"
    )
    assert h.err("PEXPIRE", "k", str(2**63 - 1)) == (
        "ERR invalid expire time in 'pexpire' command"
    )


def test_keys_glob(h: Harness, clock: ManualClock) -> None:
    h("MSET", "user:1", "a", "user:2", "b", "other", "c")
    h("PEXPIRE", "user:2", "10")
    assert sorted(h("KEYS", "user:*")) == [b"user:1", b"user:2"]
    clock.advance(20)
    assert h("KEYS", "user:*") == [b"user:1"]
    assert sorted(h("KEYS", "*")) == [b"other", b"user:1"]
    assert h("KEYS", "x?") == []


def full_scan(h: Harness, *opts: str) -> list[bytes]:
    seen: list[bytes] = []
    cursor = b"0"
    while True:
        cursor, keys = h("SCAN", cursor, *opts)
        seen.extend(keys)
        if cursor == b"0":
            return seen


def test_scan_covers_everything(h: Harness) -> None:
    for i in range(300):
        h("SET", f"k{i}", "v")
    seen = full_scan(h, "COUNT", "7")
    assert sorted(set(seen)) == sorted(f"k{i}".encode() for i in range(300))


def test_scan_match_and_type(h: Harness) -> None:
    for i in range(50):
        h("SET", f"str{i}", "v")
        h.session.db.set(f"list{i}".encode(), deque([b"x"]))
    assert sorted(full_scan(h, "MATCH", "str1*")) == sorted(
        f"str{i}".encode() for i in [1, *range(10, 20)]
    )
    lists = full_scan(h, "TYPE", "list", "COUNT", "100")
    assert len(set(lists)) == 50
    assert all(k.startswith(b"list") for k in lists)


def test_scan_skips_and_deletes_expired(h: Harness, clock: ManualClock) -> None:
    h("SET", "a", "v", "PX", "5")
    h("SET", "b", "v")
    clock.advance(10)
    assert full_scan(h) == [b"b"]
    assert h.session.db.data.get(b"a") is None


def test_scan_survives_keyspace_growth(h: Harness) -> None:
    for i in range(100):
        h("SET", f"base{i}", "v")
    seen: list[bytes] = []
    cursor = b"0"
    extra = 0
    while True:
        cursor, keys = h("SCAN", cursor, "COUNT", "5")
        seen.extend(keys)
        for _ in range(10):
            h("SET", f"extra{extra}", "v")
            extra += 1
        if cursor == b"0":
            break
    assert {f"base{i}".encode() for i in range(100)} <= set(seen)


@pytest.mark.parametrize(
    ("args", "error"),
    [
        (("x",), "ERR invalid cursor"),
        (("-1",), "ERR invalid cursor"),
        (("18446744073709551616",), "ERR invalid cursor"),
        (("0", "COUNT", "0"), "ERR syntax error"),
        (("0", "COUNT"), "ERR syntax error"),
        (("0", "BOGUS", "1"), "ERR syntax error"),
        (("0", "COUNT", "x"), "ERR value is not an integer or out of range"),
    ],
)
def test_scan_errors(h: Harness, args: tuple[str, ...], error: str) -> None:
    assert h.err("SCAN", *args) == error


def test_randomkey_dbsize(h: Harness) -> None:
    assert h("RANDOMKEY") is None
    assert h("DBSIZE") == 0
    h("MSET", "a", "1", "b", "2")
    assert h("RANDOMKEY") in (b"a", b"b")
    assert h("DBSIZE") == 2


def test_rename(h: Harness, clock: ManualClock) -> None:
    h("SET", "a", "1", "EX", "100")
    h("SET", "b", "2")
    assert h("RENAME", "a", "b") == b"OK"
    assert h("GET", "b") == b"1"
    assert h("TTL", "b") == 100
    assert h("EXISTS", "a") == 0
    assert h.err("RENAME", "a", "c") == "ERR no such key"
    assert h("RENAME", "b", "b") == b"OK"
    assert h("GET", "b") == b"1"


def test_renamenx(h: Harness) -> None:
    h("MSET", "a", "1", "b", "2")
    assert h("RENAMENX", "a", "b") == 0
    assert h("RENAMENX", "a", "a") == 0
    assert h("RENAMENX", "a", "c") == 1
    assert h("MGET", "a", "c") == [None, b"1"]
    assert h.err("RENAMENX", "zzz", "c") == "ERR no such key"


def test_copy(h: Harness) -> None:
    h.session.db.set(b"l", deque([b"x"]))
    h("EXPIRE", "l", "50")
    assert h("COPY", "l", "l2") == 1
    h.session.db.get(b"l2", deque).append(b"y")  # type: ignore[union-attr]
    assert list(h.session.db.get(b"l", deque) or []) == [b"x"]
    assert h("TTL", "l2") == 50
    assert h("COPY", "l", "l2") == 0
    assert h("COPY", "l", "l2", "REPLACE") == 1
    assert h("COPY", "missing", "x") == 0
    assert h("COPY", "l", "l", "DB", "3") == 1
    assert h.engine.keyspace.dbs[3].exists(b"l")
    assert h.err("COPY", "l", "l") == "ERR source and destination objects are the same"
    assert h.err("COPY", "l", "x", "DB", "99") == "ERR DB index is out of range"
    assert h.err("COPY", "l", "x", "BOGUS") == "ERR syntax error"


def test_select_isolates_databases(h: Harness) -> None:
    h("SET", "k", "db0")
    h("SELECT", "1")
    assert h("GET", "k") is None
    h("SET", "k", "db1")
    h("SELECT", "0")
    assert h("GET", "k") == b"db0"


def test_flushdb_flushall(h: Harness) -> None:
    h("SET", "a", "1")
    h("SELECT", "1")
    h("SET", "b", "1")
    assert h("FLUSHDB") == b"OK"
    assert h("DBSIZE") == 0
    h("SELECT", "0")
    assert h("DBSIZE") == 1
    assert h("FLUSHALL", "SYNC") == b"OK"
    assert h.engine.keyspace.key_count() == 0
    assert h.err("FLUSHALL", "NOW") == "ERR syntax error"
    assert h.err("FLUSHDB", "ASYNC", "SYNC") == "ERR syntax error"


def test_move(h: Harness, clock: ManualClock) -> None:
    h.ok("SET", "k", "v", "PX", "5000")
    assert h("MOVE", "k", "3") == 1
    assert h("EXISTS", "k") == 0
    h.ok("SELECT", "3")
    assert h("GET", "k") == b"v"
    assert h("PTTL", "k") == 5000
    assert h("MOVE", "missing", "0") == 0
    h.ok("SELECT", "0")
    h.ok("SET", "k", "other")
    h.ok("SELECT", "3")
    assert h("MOVE", "k", "0") == 0
    assert h.err("MOVE", "k", "3") == "ERR source and destination objects are the same"
    assert h.err("MOVE", "k", "16") == "ERR DB index is out of range"
    assert h.err("MOVE", "k", "x") == "ERR value is not an integer or out of range"


def test_swapdb(h: Harness) -> None:
    h.ok("SET", "a", "in0", "EX", "100")
    h.ok("SELECT", "1")
    h.ok("RPUSH", "b", "in1")
    assert h("SWAPDB", "0", "1") == b"OK"
    assert h("GET", "a") == b"in0"
    assert h("TTL", "a") == 100
    assert h("EXISTS", "b") == 0
    h.ok("SELECT", "0")
    assert h("LRANGE", "b", "0", "-1") == [b"in1"]
    assert h("SWAPDB", "2", "2") == b"OK"
    assert h.err("SWAPDB", "x", "1") == "ERR invalid first DB index"
    assert h.err("SWAPDB", "1", "x") == "ERR invalid second DB index"
    assert h.err("SWAPDB", "0", "99") == "ERR DB index is out of range"


def test_swapdb_invalidates_watches_on_both_sides(h: Harness) -> None:
    other = h.new_session()
    h.ok("SELECT", "1")
    h.ok("SET", "x", "1")
    h.ok("SELECT", "0")
    h.ok("WATCH", "x")
    h("SWAPDB", "0", "1", session=other)
    h.ok("MULTI")
    h.ok("GET", "x")
    assert h("EXEC") is NULL_ARRAY
