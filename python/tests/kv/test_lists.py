# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.resp import NULL_ARRAY

from .conftest import Harness

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


def items(h: Harness, key: str = "l") -> list[bytes]:
    reply = h("LRANGE", key, 0, -1)
    assert isinstance(reply, list)
    return reply


def test_push_and_range(h: Harness) -> None:
    assert h("RPUSH", "l", "a", "b") == 2
    assert h("LPUSH", "l", "x", "y") == 4
    assert items(h) == [b"y", b"x", b"a", b"b"]
    assert h("LLEN", "l") == 4
    assert h("LLEN", "missing") == 0


def test_pushx_needs_existing_list(h: Harness) -> None:
    assert h("LPUSHX", "l", "a") == 0
    assert h("RPUSHX", "l", "a") == 0
    assert h("EXISTS", "l") == 0
    h("RPUSH", "l", "a")
    assert h("LPUSHX", "l", "z") == 2
    assert h("RPUSHX", "l", "b", "c") == 4
    assert items(h) == [b"z", b"a", b"b", b"c"]


def test_pop_single_and_count(h: Harness) -> None:
    h("RPUSH", "l", "a", "b", "c", "d")
    assert h("LPOP", "l") == b"a"
    assert h("RPOP", "l") == b"d"
    assert h("LPOP", "l", 0) == []
    assert h("RPOP", "l", 5) == [b"c", b"b"]
    assert h("EXISTS", "l") == 0
    assert h("LPOP", "l") is None
    assert h("LPOP", "l", 2) is NULL_ARRAY
    assert h.err("LPOP", "l", -1) == "ERR value is out of range, must be positive"
    assert h.err("LPOP", "l", 1, 2) == "ERR syntax error"


@pytest.mark.parametrize(
    ("start", "stop", "expected"),
    [
        (0, 0, [b"a"]),
        (-3, 2, [b"c"]),
        (-100, 100, [b"a", b"b", b"c", b"d", b"e"]),
        (5, 10, []),
        (3, 1, []),
        (-2, -1, [b"d", b"e"]),
    ],
)
def test_lrange_indexes(
    h: Harness, start: int, stop: int, expected: list[bytes]
) -> None:
    h("RPUSH", "l", "a", "b", "c", "d", "e")
    assert h("LRANGE", "l", start, stop) == expected


def test_lindex_lset(h: Harness) -> None:
    h("RPUSH", "l", "a", "b", "c")
    assert h("LINDEX", "l", 0) == b"a"
    assert h("LINDEX", "l", -1) == b"c"
    assert h("LINDEX", "l", 3) is None
    assert h("LINDEX", "missing", 0) is None
    assert h("LSET", "l", -2, "B") == b"OK"
    assert items(h) == [b"a", b"B", b"c"]
    assert h.err("LSET", "l", 3, "x") == "ERR index out of range"
    assert h.err("LSET", "missing", 0, "x") == "ERR no such key"


@pytest.mark.parametrize(
    ("count", "removed", "remaining"),
    [
        (0, 3, [b"b", b"c"]),
        (2, 2, [b"b", b"c", b"a"]),
        (-2, 2, [b"a", b"b", b"c"]),
        (10, 3, [b"b", b"c"]),
    ],
)
def test_lrem(h: Harness, count: int, removed: int, remaining: list[bytes]) -> None:
    h("RPUSH", "l", "a", "b", "a", "c", "a")
    assert h("LREM", "l", count, "a") == removed
    assert items(h) == remaining


def test_lrem_deletes_empty_list(h: Harness) -> None:
    h("RPUSH", "l", "a", "a")
    assert h("LREM", "l", 0, "a") == 2
    assert h("EXISTS", "l") == 0
    assert h("LREM", "l", 0, "a") == 0


@pytest.mark.parametrize(
    ("start", "stop", "remaining"),
    [
        (1, -1, [b"b", b"c", b"d"]),
        (0, 1, [b"a", b"b"]),
        (-2, -1, [b"c", b"d"]),
        (1, 1, [b"b"]),
    ],
)
def test_ltrim(h: Harness, start: int, stop: int, remaining: list[bytes]) -> None:
    h("RPUSH", "l", "a", "b", "c", "d")
    assert h("LTRIM", "l", start, stop) == b"OK"
    assert items(h) == remaining


def test_ltrim_to_nothing_deletes(h: Harness) -> None:
    h("RPUSH", "l", "a", "b")
    assert h("LTRIM", "l", 5, 10) == b"OK"
    assert h("EXISTS", "l") == 0
    assert h("LTRIM", "missing", 0, 1) == b"OK"


def test_linsert(h: Harness) -> None:
    h("RPUSH", "l", "a", "c")
    assert h("LINSERT", "l", "BEFORE", "c", "b") == 3
    assert h("LINSERT", "l", "after", "c", "d") == 4
    assert items(h) == [b"a", b"b", b"c", b"d"]
    assert h("LINSERT", "l", "BEFORE", "zz", "x") == -1
    assert h("LINSERT", "missing", "BEFORE", "a", "x") == 0
    assert h.err("LINSERT", "l", "MIDDLE", "a", "x") == "ERR syntax error"


def test_lpos(h: Harness) -> None:
    h("RPUSH", "l", "a", "b", "c", "1", "2", "3", "c", "c")
    assert h("LPOS", "l", "c") == 2
    assert h("LPOS", "l", "c", "RANK", 2) == 6
    assert h("LPOS", "l", "c", "RANK", -1) == 7
    assert h("LPOS", "l", "c", "COUNT", 2) == [2, 6]
    assert h("LPOS", "l", "c", "COUNT", 0) == [2, 6, 7]
    assert h("LPOS", "l", "c", "RANK", -1, "COUNT", 2) == [7, 6]
    assert h("LPOS", "l", "c", "MAXLEN", 2) is None
    assert h("LPOS", "l", "c", "COUNT", 0, "MAXLEN", 7) == [2, 6]
    assert h("LPOS", "l", "zz") is None
    assert h("LPOS", "l", "zz", "COUNT", 1) == []
    assert h("LPOS", "missing", "a") is None
    assert h.err("LPOS", "l", "c", "RANK", 0).startswith("ERR RANK can't be zero")
    assert h.err("LPOS", "l", "c", "COUNT", -1) == "ERR COUNT can't be negative"
    assert h.err("LPOS", "l", "c", "MAXLEN", -1) == "ERR MAXLEN can't be negative"
    assert h.err("LPOS", "l", "c", "RANK") == "ERR syntax error"
    assert h.err("LPOS", "l", "c", "FOO", 1) == "ERR syntax error"


def test_lmove_and_rpoplpush(h: Harness) -> None:
    h("RPUSH", "src", "a", "b", "c")
    assert h("LMOVE", "src", "dst", "RIGHT", "LEFT") == b"c"
    assert h("LMOVE", "src", "dst", "LEFT", "RIGHT") == b"a"
    assert items(h, "dst") == [b"c", b"a"]
    assert h("RPOPLPUSH", "src", "dst") == b"b"
    assert h("EXISTS", "src") == 0
    assert items(h, "dst") == [b"b", b"c", b"a"]
    assert h("LMOVE", "src", "dst", "LEFT", "LEFT") is None
    assert h.err("LMOVE", "dst", "x", "UP", "LEFT") == "ERR syntax error"


def test_lmove_rotates_same_list(h: Harness) -> None:
    h("RPUSH", "l", "a", "b", "c")
    assert h("LMOVE", "l", "l", "LEFT", "RIGHT") == b"a"
    assert items(h) == [b"b", b"c", b"a"]


def test_lmove_wrongtype_destination_changes_nothing(h: Harness) -> None:
    h("RPUSH", "l", "a")
    h("SET", "s", "x")
    assert h.err("LMOVE", "l", "s", "LEFT", "LEFT") == WRONGTYPE
    assert items(h) == [b"a"]


@pytest.mark.parametrize(
    "cmd",
    [
        ("LPUSH", "s", "a"),
        ("LPOP", "s"),
        ("LRANGE", "s", 0, 1),
        ("LLEN", "s"),
        ("LINDEX", "s", 0),
        ("LSET", "s", 0, "a"),
        ("LREM", "s", 0, "a"),
        ("LTRIM", "s", 0, 1),
        ("LINSERT", "s", "BEFORE", "a", "b"),
        ("LPOS", "s", "a"),
        ("LMOVE", "s", "d", "LEFT", "LEFT"),
    ],
)
def test_list_commands_reject_strings(h: Harness, cmd: tuple[object, ...]) -> None:
    h("SET", "s", "x")
    assert h.err(*cmd) == WRONGTYPE
