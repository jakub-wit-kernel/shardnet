# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.resp import encode

from .conftest import Harness

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


@pytest.fixture
def z(h: Harness) -> Harness:
    h("ZADD", "z", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e")
    return h


def test_zadd_basic(h: Harness) -> None:
    assert h("ZADD", "z", "1", "a", "2", "b") == 2
    assert h("ZADD", "z", "3", "a", "2", "b", "4", "c") == 1
    assert h("ZSCORE", "z", "a") == 3.0
    assert h("ZCARD", "z") == 3
    assert h("ZSCORE", "z", "nope") is None
    assert h("ZSCORE", "missing", "a") is None


def test_zadd_flags(h: Harness) -> None:
    h("ZADD", "z", "5", "a")
    assert h("ZADD", "z", "NX", "1", "a", "1", "b") == 1
    assert h("ZSCORE", "z", "a") == 5.0
    assert h("ZADD", "z", "XX", "6", "a", "1", "new") == 0
    assert h("ZSCORE", "z", "a") == 6.0
    assert h("ZSCORE", "z", "new") is None
    assert h("ZADD", "z", "CH", "7", "a", "1", "b", "9", "c") == 2
    assert h("ZADD", "z", "GT", "CH", "1", "a", "10", "b") == 1
    assert h("ZSCORE", "z", "a") == 7.0
    assert h("ZADD", "z", "LT", "CH", "1", "a", "20", "b") == 1
    assert (h("ZSCORE", "z", "a"), h("ZSCORE", "z", "b")) == (1.0, 10.0)
    assert h("ZADD", "z", "GT", "3", "fresh") == 1


def test_zadd_incr(h: Harness) -> None:
    assert h("ZADD", "z", "INCR", "2.5", "a") == 2.5
    assert h("ZADD", "z", "INCR", "1", "a") == 3.5
    assert h("ZADD", "z", "NX", "INCR", "1", "a") is None
    assert h("ZADD", "z", "XX", "INCR", "1", "zz") is None
    assert h("ZADD", "z", "GT", "INCR", "-1", "a") is None
    h("ZADD", "z", "inf", "x")
    assert h.err("ZADD", "z", "INCR", "-inf", "x") == (
        "ERR resulting score is not a number (NaN)"
    )


@pytest.mark.parametrize(
    ("args", "error"),
    [
        (
            ("NX", "XX", "1", "a"),
            "ERR XX and NX options at the same time are not compatible",
        ),
        (
            ("NX", "GT", "1", "a"),
            "ERR GT, LT, and/or NX options at the same time are not compatible",
        ),
        (
            ("GT", "LT", "1", "a"),
            "ERR GT, LT, and/or NX options at the same time are not compatible",
        ),
        (
            ("INCR", "1", "a", "2", "b"),
            "ERR INCR option supports a single increment-element pair",
        ),
        (("1", "a", "2"), "ERR syntax error"),
        (("NX", "CH"), "ERR syntax error"),
        (("x", "a"), "ERR value is not a valid float"),
        (("nan", "a"), "ERR value is not a valid float"),
    ],
)
def test_zadd_errors(h: Harness, args: tuple[str, ...], error: str) -> None:
    assert h.err("ZADD", "z", *args) == error
    assert h("EXISTS", "z") == 0


def test_zincrby_zrem(h: Harness) -> None:
    assert h("ZINCRBY", "z", "2", "a") == 2.0
    assert h("ZINCRBY", "z", "-0.5", "a") == 1.5
    h("ZADD", "z", "inf", "i")
    assert (
        h.err("ZINCRBY", "z", "-inf", "i")
        == "ERR resulting score is not a number (NaN)"
    )
    assert h("ZREM", "z", "a", "nope") == 1
    assert h("ZREM", "z", "i") == 1
    assert h("EXISTS", "z") == 0
    assert h("ZREM", "z", "a") == 0


def test_score_encoding(h: Harness) -> None:
    h("ZADD", "z", "1.5", "a")
    reply = h("ZSCORE", "z", "a")
    assert encode(reply, 2) == b"$3\r\n1.5\r\n"
    assert encode(reply, 3) == b",1.5\r\n"


def test_zrank_zrevrank(z: Harness) -> None:
    assert z("ZRANK", "z", "a") == 0
    assert z("ZRANK", "z", "e") == 4
    assert z("ZREVRANK", "z", "a") == 4
    assert z("ZRANK", "z", "nope") is None
    assert z("ZRANK", "missing", "a") is None
    assert z("ZRANK", "z", "c", "WITHSCORE") == [2, 3.0]
    assert z("ZREVRANK", "z", "c", "WITHSCORE") == [2, 3.0]
    assert z.err("ZRANK", "z", "c", "BOGUS") == "ERR syntax error"


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (("0", "-1"), [b"a", b"b", b"c", b"d", b"e"]),
        (("1", "2"), [b"b", b"c"]),
        (("-2", "-1"), [b"d", b"e"]),
        (("3", "1"), []),
        (("0", "0", "REV"), [b"e"]),
        (("0", "1", "REV"), [b"e", b"d"]),
        (("2", "4", "BYSCORE"), [b"b", b"c", b"d"]),
        (("(2", "4", "BYSCORE"), [b"c", b"d"]),
        (("-inf", "+inf", "BYSCORE", "LIMIT", "1", "2"), [b"b", b"c"]),
        (("4", "2", "BYSCORE", "REV"), [b"d", b"c", b"b"]),
        (("+inf", "(4", "BYSCORE", "REV"), [b"e"]),
        (("+inf", "-inf", "BYSCORE", "REV", "LIMIT", "0", "2"), [b"e", b"d"]),
        (("0", "10", "BYSCORE", "LIMIT", "-1", "2"), []),
        (("0", "10", "BYSCORE", "LIMIT", "3", "-1"), [b"d", b"e"]),
        (("5", "1", "BYSCORE"), []),
    ],
)
def test_zrange_forms(z: Harness, args: tuple[str, ...], expected: list[bytes]) -> None:
    assert z("ZRANGE", "z", *args) == expected


def test_zrange_withscores_per_protocol(z: Harness) -> None:
    assert z("ZRANGE", "z", "0", "1", "WITHSCORES") == [b"a", 1.0, b"b", 2.0]
    z.session.protocol = 3
    assert z("ZRANGE", "z", "0", "1", "WITHSCORES") == [[b"a", 1.0], [b"b", 2.0]]


def test_zrange_bylex(h: Harness) -> None:
    h("ZADD", "z", "0", "a", "0", "b", "0", "c", "0", "d", "0", "e")
    assert h("ZRANGE", "z", "[b", "(d", "BYLEX") == [b"b", b"c"]
    assert h("ZRANGE", "z", "-", "+", "BYLEX", "LIMIT", "1", "2") == [b"b", b"c"]
    assert h("ZRANGE", "z", "+", "[c", "BYLEX", "REV") == [b"e", b"d", b"c"]
    assert h("ZRANGEBYLEX", "z", "(a", "[c") == [b"b", b"c"]
    assert h("ZREVRANGEBYLEX", "z", "[c", "-") == [b"c", b"b", b"a"]
    assert h("ZLEXCOUNT", "z", "[b", "+") == 4
    assert h.err("ZRANGE", "z", "b", "c", "BYLEX") == (
        "ERR min or max not valid string range item"
    )
    assert h.err("ZRANGE", "z", "-", "+", "BYLEX", "WITHSCORES") == (
        "ERR syntax error, WITHSCORES not supported in combination with BYLEX"
    )


def test_zrange_errors(z: Harness) -> None:
    assert z.err("ZRANGE", "z", "0", "1", "LIMIT", "0", "1") == (
        "ERR syntax error, LIMIT is only supported in combination with either "
        "BYSCORE or BYLEX"
    )
    assert (
        z.err("ZRANGE", "z", "a", "1") == "ERR value is not an integer or out of range"
    )
    assert z.err("ZRANGE", "z", "x", "1", "BYSCORE") == "ERR min or max is not a float"
    assert z.err("ZRANGE", "missing", "x", "1", "BYSCORE") == (
        "ERR min or max is not a float"
    )
    assert z.err("ZRANGE", "z", "0", "1", "BOGUS") == "ERR syntax error"
    assert z.err("ZRANGE", "z", "0", "1", "BYSCORE", "LIMIT", "0") == "ERR syntax error"
    assert z("ZRANGE", "missing", "0", "-1") == []


def test_legacy_range_commands(z: Harness) -> None:
    assert z("ZREVRANGE", "z", "0", "1", "WITHSCORES") == [b"e", 5.0, b"d", 4.0]
    assert z("ZRANGEBYSCORE", "z", "2", "(4") == [b"b", b"c"]
    assert z("ZRANGEBYSCORE", "z", "-inf", "inf", "WITHSCORES", "LIMIT", "4", "5") == [
        b"e",
        5.0,
    ]
    assert z("ZREVRANGEBYSCORE", "z", "4", "2") == [b"d", b"c", b"b"]
    assert z.err("ZREVRANGE", "z", "0", "1", "LIMIT", "0", "1") == "ERR syntax error"


def test_zcount(z: Harness) -> None:
    assert z("ZCOUNT", "z", "2", "4") == 3
    assert z("ZCOUNT", "z", "(2", "(4") == 1
    assert z("ZCOUNT", "z", "-inf", "+inf") == 5
    assert z("ZCOUNT", "z", "10", "20") == 0
    assert z("ZCOUNT", "missing", "0", "1") == 0
    assert z.err("ZCOUNT", "z", "a", "1") == "ERR min or max is not a float"


def test_zremrange(z: Harness) -> None:
    assert z("ZREMRANGEBYSCORE", "z", "(1", "2") == 1
    assert z("ZRANGE", "z", "0", "-1") == [b"a", b"c", b"d", b"e"]
    assert z("ZREMRANGEBYRANK", "z", "-2", "-1") == 2
    assert z("ZRANGE", "z", "0", "-1") == [b"a", b"c"]
    assert z("ZREMRANGEBYRANK", "z", "5", "10") == 0
    z("ZADD", "z", "0", "aa")
    assert z("ZREMRANGEBYLEX", "z", "-", "+") == 3
    assert z("EXISTS", "z") == 0
    assert z("ZREMRANGEBYSCORE", "z", "0", "1") == 0
    assert (
        z.err("ZREMRANGEBYSCORE", "missing", "x", "1")
        == "ERR min or max is not a float"
    )


def test_zpop(z: Harness) -> None:
    logged: list[list[bytes]] = []
    z.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    assert z("ZPOPMIN", "z") == [b"a", 1.0]
    assert logged[-1] == [b"ZREM", b"z", b"a"]
    assert z("ZPOPMAX", "z", "2") == [b"e", 5.0, b"d", 4.0]
    z.session.protocol = 3
    assert z("ZPOPMIN", "z", "5") == [[b"b", 2.0], [b"c", 3.0]]
    assert z("EXISTS", "z") == 0
    assert z("ZPOPMIN", "z") == []
    assert z.err("ZPOPMIN", "z", "-1") == "ERR value is out of range, must be positive"


def test_zmscore(z: Harness) -> None:
    assert z("ZMSCORE", "z", "a", "nope", "e") == [1.0, None, 5.0]
    assert z("ZMSCORE", "missing", "a") == [None]


def test_zscan(h: Harness) -> None:
    for i in range(100):
        h("ZADD", "z", str(i), f"m{i}")
    seen: dict[bytes, bytes] = {}
    cursor = b"0"
    while True:
        cursor, flat = h("ZSCAN", "z", cursor, "COUNT", "10")
        seen.update(zip(flat[::2], flat[1::2], strict=True))
        if cursor == b"0":
            break
    assert seen == {f"m{i}".encode(): str(i).encode() for i in range(100)}
    assert h("ZSCAN", "missing", "0") == [b"0", []]


def test_equal_scores_order_by_member(h: Harness) -> None:
    h("ZADD", "z", "1", "c", "1", "a", "1", "b", "0", "z")
    assert h("ZRANGE", "z", "0", "-1") == [b"z", b"a", b"b", b"c"]


@pytest.mark.parametrize(
    "cmd",
    [
        ("ZADD", "s", "1", "a"),
        ("ZSCORE", "s", "a"),
        ("ZRANGE", "s", "0", "1"),
        ("ZRANK", "s", "a"),
        ("ZCARD", "s"),
        ("ZCOUNT", "s", "0", "1"),
        ("ZINCRBY", "s", "1", "a"),
        ("ZREM", "s", "a"),
        ("ZPOPMIN", "s"),
        ("ZREMRANGEBYRANK", "s", "0", "1"),
        ("ZSCAN", "s", "0"),
    ],
)
def test_zset_commands_reject_strings(h: Harness, cmd: tuple[str, ...]) -> None:
    h("SET", "s", "x")
    assert h.err(*cmd) == WRONGTYPE
