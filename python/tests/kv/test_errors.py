# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import math

import pytest

from shardnet.kv.errors import (
    arity_error,
    parse_float,
    parse_int,
    parse_positive_int,
    parse_timeout,
)
from shardnet.kv.resp import ReplyError
from shardnet.kv.zset import ZSet


@pytest.mark.parametrize(
    ("arg", "value"),
    [(b"0", 0), (b"-1", -1), (b"42", 42), (b"9223372036854775807", 2**63 - 1)],
)
def test_parse_int_accepts_canonical_integers(arg: bytes, value: int) -> None:
    assert parse_int(arg) == value


@pytest.mark.parametrize(
    "arg",
    [b"", b"+1", b"01", b"-0", b"1_0", b" 1", b"1 ", b"1.0", b"9223372036854775808"],
)
def test_parse_int_rejects_everything_else(arg: bytes) -> None:
    with pytest.raises(ReplyError, match="not an integer or out of range"):
        parse_int(arg)


@pytest.mark.parametrize(
    ("arg", "value"),
    [(b"1", 1.0), (b"-1.5", -1.5), (b".5", 0.5), (b"1e3", 1000.0), (b"+inf", math.inf)],
)
def test_parse_float(arg: bytes, value: float) -> None:
    assert parse_float(arg) == value


@pytest.mark.parametrize("arg", [b"nan", b"", b"1_0", b"abc", b" 1", b"0x10"])
def test_parse_float_rejects(arg: bytes) -> None:
    with pytest.raises(ReplyError, match="not a valid float"):
        parse_float(arg)


def test_parse_positive_int() -> None:
    assert parse_positive_int(b"3", "count") == 3
    with pytest.raises(ReplyError, match="ERR count must be positive"):
        parse_positive_int(b"0", "count")


def test_parse_timeout() -> None:
    assert parse_timeout(b"0.5") == 0.5
    with pytest.raises(ReplyError, match="timeout is negative"):
        parse_timeout(b"-1")
    with pytest.raises(ReplyError, match="not a float or out of range"):
        parse_timeout(b"x")
    with pytest.raises(ReplyError, match="out of range"):
        parse_timeout(b"inf")


def test_arity_error_message() -> None:
    assert arity_error("GET").message == (
        "ERR wrong number of arguments for 'get' command"
    )


def test_zset_keeps_dict_and_skiplist_in_sync() -> None:
    zs = ZSet()
    assert zs.set(b"a", 2.0)
    assert zs.set(b"b", 1.0)
    assert not zs.set(b"a", 0.5)
    assert zs.items() == [(b"a", 0.5), (b"b", 1.0)]
    assert zs.rank(b"b") == 1
    assert zs.rank(b"zz") is None
    assert zs.remove(b"a")
    assert not zs.remove(b"a")
    assert b"b" in zs
    assert len(zs) == 1
    clone = zs.copy()
    clone.set(b"c", 3.0)
    assert len(zs) == 1
    assert [n.member for n in clone] == [b"b", b"c"]
