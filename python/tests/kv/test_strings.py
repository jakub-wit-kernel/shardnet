# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.commands.strings import format_human
from shardnet.kv.containers import HashValue, SetValue

from .conftest import Harness, ManualClock

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


def test_get_set(h: Harness) -> None:
    assert h("GET", "k") is None
    assert h("SET", "k", "v") == b"OK"
    assert h("GET", "k") == b"v"


def test_set_nx_xx(h: Harness) -> None:
    assert h("SET", "k", "1", "XX") is None
    assert h("GET", "k") is None
    assert h("SET", "k", "1", "NX") == b"OK"
    assert h("SET", "k", "2", "NX") is None
    assert h("SET", "k", "3", "xx") == b"OK"
    assert h("GET", "k") == b"3"


def test_set_get_option(h: Harness) -> None:
    assert h("SET", "k", "1", "GET") is None
    assert h("SET", "k", "2", "GET") == b"1"
    assert h("SET", "k", "3", "NX", "GET") == b"2"
    assert h("GET", "k") == b"2"
    assert h("SET", "new", "x", "XX", "GET") is None
    assert h("GET", "new") is None


@pytest.mark.parametrize(
    "opts",
    [
        ("NX", "XX"),
        ("EX", "10", "PX", "100"),
        ("EX", "10", "KEEPTTL"),
        ("KEEPTTL", "EX", "10"),
        ("GET", "GET"),
        ("EX",),
        ("BOGUS",),
    ],
)
def test_set_syntax_errors(h: Harness, opts: tuple[str, ...]) -> None:
    assert h.err("SET", "k", "v", *opts) == "ERR syntax error"


@pytest.mark.parametrize("ttl", ["0", "-5", "9223372036854775807"])
def test_set_invalid_expire(h: Harness, ttl: str) -> None:
    assert (
        h.err("SET", "k", "v", "EX", ttl) == "ERR invalid expire time in 'set' command"
    )


def test_set_expire_value_must_be_integer(h: Harness) -> None:
    assert h.err("SET", "k", "v", "PX", "1.5") == (
        "ERR value is not an integer or out of range"
    )


def test_set_expiry_options(h: Harness, clock: ManualClock) -> None:
    db = h.session.db
    h("SET", "a", "v", "EX", "10")
    assert db.get_expire(b"a") == clock.ms + 10_000
    h("SET", "b", "v", "PX", "1500")
    assert db.get_expire(b"b") == clock.ms + 1500
    h("SET", "c", "v", "EXAT", str(clock.ms // 1000 + 5))
    assert db.get_expire(b"c") == (clock.ms // 1000 + 5) * 1000
    h("SET", "d", "v", "PXAT", str(clock.ms + 7))
    assert db.get_expire(b"d") == clock.ms + 7
    h("SET", "d", "w", "KEEPTTL")
    assert db.get_expire(b"d") == clock.ms + 7
    h("SET", "d", "x")
    assert db.get_expire(b"d") is None
    clock.advance(1500)
    assert h("GET", "b") is None
    assert h("GET", "a") == b"v"


def test_set_with_get_on_wrong_type(h: Harness) -> None:
    h.session.db.set(b"h", HashValue([(b"f", b"v")]))
    assert h.err("SET", "h", "v", "GET") == WRONGTYPE
    assert h("SET", "h", "v") == b"OK"


def test_get_wrongtype(h: Harness) -> None:
    h.session.db.set(b"s", SetValue([b"m"]))
    for cmd in (("GET", "s"), ("APPEND", "s", "x"), ("INCR", "s"), ("STRLEN", "s")):
        assert h.err(*cmd) == WRONGTYPE


def test_setnx_setex_psetex_getset(h: Harness, clock: ManualClock) -> None:
    assert h("SETNX", "k", "1") == 1
    assert h("SETNX", "k", "2") == 0
    assert h("SETEX", "e", "10", "v") == b"OK"
    assert h.session.db.get_expire(b"e") == clock.ms + 10_000
    assert h("PSETEX", "p", "10", "v") == b"OK"
    assert h.err("SETEX", "e", "0", "v") == "ERR invalid expire time in 'setex' command"
    assert h("GETSET", "k", "3") == b"1"
    assert h("GETSET", "missing", "3") is None


def test_mget_mset_msetnx(h: Harness) -> None:
    assert h("MSET", "a", "1", "b", "2") == b"OK"
    h.session.db.set(b"l", SetValue([b"x"]))
    assert h("MGET", "a", "b", "c", "l") == [b"1", b"2", None, None]
    assert (
        h.err("MSET", "a", "1", "b")
        == "ERR wrong number of arguments for 'mset' command"
    )
    assert h("MSETNX", "x", "1", "a", "9") == 0
    assert h("GET", "x") is None
    assert h("MSETNX", "x", "1", "y", "2") == 1
    assert h("MGET", "x", "y") == [b"1", b"2"]


def test_incr_family(h: Harness) -> None:
    assert h("INCR", "n") == 1
    assert h("INCRBY", "n", "10") == 11
    assert h("DECR", "n") == 10
    assert h("DECRBY", "n", "-5") == 15
    assert h("GET", "n") == b"15"
    h("SET", "big", str(2**63 - 1))
    assert h.err("INCR", "big") == "ERR increment or decrement would overflow"
    assert h.err("DECRBY", "n", str(-(2**63))) == "ERR decrement would overflow"
    h("SET", "s", "abc")
    assert h.err("INCR", "s") == "ERR value is not an integer or out of range"
    h("SET", "sp", " 1")
    assert h.err("INCR", "sp") == "ERR value is not an integer or out of range"
    assert h.err("INCRBY", "n", "1.5") == "ERR value is not an integer or out of range"


def test_incr_keeps_ttl(h: Harness, clock: ManualClock) -> None:
    h("SET", "n", "1", "EX", "100")
    h("INCR", "n")
    assert h.session.db.get_expire(b"n") == clock.ms + 100_000


def test_incrbyfloat(h: Harness) -> None:
    assert h("INCRBYFLOAT", "f", "10.5") == b"10.5"
    assert h("INCRBYFLOAT", "f", "0.1") == b"10.6"
    assert h("INCRBYFLOAT", "f", "-10.6") == b"0"
    assert h("INCRBYFLOAT", "f", "5e3") == b"5000"
    assert h.err("INCRBYFLOAT", "f", "inf") == (
        "ERR increment would produce NaN or Infinity"
    )
    assert h.err("INCRBYFLOAT", "f", "x") == "ERR value is not a valid float"
    h("SET", "s", "abc")
    assert h.err("INCRBYFLOAT", "s", "1") == "ERR value is not a valid float"


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (3.0, b"3"),
        (0.1, b"0.1"),
        (1e20, b"100000000000000000000"),
        (1.5e-7, b"0.00000015"),
    ],
)
def test_format_human(value: float, text: bytes) -> None:
    assert format_human(value) == text


def test_append_strlen(h: Harness) -> None:
    assert h("APPEND", "k", "hello") == 5
    assert h("APPEND", "k", " world") == 11
    assert h("GET", "k") == b"hello world"
    assert h("STRLEN", "k") == 11
    assert h("STRLEN", "missing") == 0


@pytest.mark.parametrize(
    ("start", "end", "expected"),
    [
        (0, 3, b"This"),
        (-3, -1, b"ing"),
        (0, -1, b"This is a string"),
        (10, 100, b"string"),
        (5, 3, b""),
        (-1, -5, b""),
        (-100, 3, b"This"),
        (100, 200, b""),
    ],
)
def test_getrange(h: Harness, start: int, end: int, expected: bytes) -> None:
    h("SET", "k", "This is a string")
    assert h("GETRANGE", "k", start, end) == expected


def test_getrange_missing_and_errors(h: Harness) -> None:
    assert h("GETRANGE", "missing", 0, -1) == b""
    assert (
        h.err("GETRANGE", "k", "a", "1")
        == "ERR value is not an integer or out of range"
    )


def test_setrange(h: Harness) -> None:
    h("SET", "k", "Hello World")
    assert h("SETRANGE", "k", 6, "Redis") == 11
    assert h("GET", "k") == b"Hello Redis"
    assert h("SETRANGE", "pad", 3, "x") == 4
    assert h("GET", "pad") == b"\x00\x00\x00x"
    assert h("SETRANGE", "none", 5, "") == 0
    assert h("GET", "none") is None
    assert h.err("SETRANGE", "k", -1, "x") == "ERR offset is out of range"
    assert h.err("SETRANGE", "k", 512 * 1024 * 1024, "x") == (
        "ERR string exceeds maximum allowed size (proto-max-bulk-len)"
    )


def test_getdel(h: Harness) -> None:
    h("SET", "k", "v")
    assert h("GETDEL", "k") == b"v"
    assert h("GETDEL", "k") is None
    h.session.db.set(b"h", HashValue([(b"f", b"v")]))
    assert h.err("GETDEL", "h") == WRONGTYPE


def test_getex(h: Harness, clock: ManualClock) -> None:
    db = h.session.db
    h("SET", "k", "v")
    assert h("GETEX", "k") == b"v"
    assert h("GETEX", "k", "EX", "5") == b"v"
    assert db.get_expire(b"k") == clock.ms + 5000
    assert h("GETEX", "k", "PERSIST") == b"v"
    assert db.get_expire(b"k") is None
    assert h("GETEX", "missing", "EX", "5") is None
    assert h.err("GETEX", "k", "EX", "5", "PERSIST") == "ERR syntax error"
    assert h.err("GETEX", "k", "EX") == "ERR syntax error"
    assert (
        h.err("GETEX", "k", "PX", "0") == "ERR invalid expire time in 'getex' command"
    )


def test_propagation_uses_absolute_expiry(h: Harness, clock: ManualClock) -> None:
    logged: list[list[bytes]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    h("SET", "k", "v", "EX", "10", "GET")
    h("SET", "k", "v", "NX")
    h("GET", "k")
    h("INCRBYFLOAT", "f", "1.5")
    h("GETEX", "k", "PX", "100")
    h("SETEX", "e", "1", "v")
    h("SET", "k", "w", "KEEPTTL")
    assert logged == [
        [b"SET", b"k", b"v", b"PXAT", b"%d" % (clock.ms + 10_000)],
        [b"SET", b"f", b"1.5", b"KEEPTTL"],
        [b"PEXPIREAT", b"k", b"%d" % (clock.ms + 100)],
        [b"SET", b"e", b"v", b"PXAT", b"%d" % (clock.ms + 1000)],
        [b"SET", b"k", b"w", b"KEEPTTL"],
    ]
