# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.resp import RespSet, encode

from .conftest import Harness

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


def members(h: Harness, key: str) -> list[bytes]:
    return sorted(h("SMEMBERS", key))


def test_sadd_srem_smembers(h: Harness) -> None:
    assert h("SADD", "s", "a", "b", "a") == 2
    assert h("SADD", "s", "b", "c") == 1
    assert members(h, "s") == [b"a", b"b", b"c"]
    assert h("SREM", "s", "a", "zz") == 1
    assert h("SREM", "s", "b", "c") == 2
    assert h("EXISTS", "s") == 0
    assert h("SREM", "s", "a") == 0
    assert h("SMEMBERS", "s") == []


def test_smembers_is_a_resp3_set(h: Harness) -> None:
    h("SADD", "s", "a")
    reply = h("SMEMBERS", "s")
    assert isinstance(reply, RespSet)
    assert encode(reply, 3) == b"~1\r\n$1\r\na\r\n"
    assert encode(reply, 2) == b"*1\r\n$1\r\na\r\n"


def test_membership(h: Harness) -> None:
    h("SADD", "s", "a", "b")
    assert h("SISMEMBER", "s", "a") == 1
    assert h("SISMEMBER", "s", "z") == 0
    assert h("SISMEMBER", "missing", "a") == 0
    assert h("SMISMEMBER", "s", "a", "z", "b") == [1, 0, 1]
    assert h("SMISMEMBER", "missing", "a") == [0]
    assert h("SCARD", "s") == 2
    assert h("SCARD", "missing") == 0


def test_algebra(h: Harness) -> None:
    h("SADD", "a", "1", "2", "3", "4")
    h("SADD", "b", "3", "4", "5")
    h("SADD", "c", "4", "6")
    assert sorted(h("SINTER", "a", "b", "c")) == [b"4"]
    assert sorted(h("SINTER", "a", "missing")) == []
    assert sorted(h("SUNION", "a", "b", "missing")) == [
        b"1",
        b"2",
        b"3",
        b"4",
        b"5",
    ]
    assert sorted(h("SDIFF", "a", "b", "c")) == [b"1", b"2"]
    assert sorted(h("SDIFF", "missing", "a")) == []
    assert sorted(h("SDIFF", "a")) == [b"1", b"2", b"3", b"4"]


def test_algebra_wrongtype_even_after_missing_key(h: Harness) -> None:
    h("SET", "str", "x")
    assert h.err("SINTER", "missing", "str") == WRONGTYPE
    assert h.err("SUNION", "str") == WRONGTYPE


def test_store_variants(h: Harness) -> None:
    h("SADD", "a", "1", "2", "3")
    h("SADD", "b", "2", "3", "4")
    assert h("SINTERSTORE", "dst", "a", "b") == 2
    assert members(h, "dst") == [b"2", b"3"]
    assert h("SUNIONSTORE", "dst", "a", "b") == 4
    assert h("SDIFFSTORE", "dst", "a", "b") == 1
    assert members(h, "dst") == [b"1"]
    h("SET", "str", "x")
    assert h("SINTERSTORE", "str", "a", "missing") == 0
    assert h("EXISTS", "str") == 0
    assert h("SUNIONSTORE", "a", "a", "b") == 4


def test_spop(h: Harness) -> None:
    logged: list[list[bytes]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    h("SADD", "s", "a", "b", "c", "d")
    one = h("SPOP", "s")
    assert one in (b"a", b"b", b"c", b"d")
    assert logged[-1] == [b"SREM", b"s", one]
    two = h("SPOP", "s", "2")
    assert len(two) == 2
    assert one not in two
    assert logged[-1] == [b"SREM", b"s", *two]
    rest = h("SPOP", "s", "10")
    assert len(rest) == 1
    assert h("EXISTS", "s") == 0
    assert h("SPOP", "s") is None
    assert h("SPOP", "s", "3") == []
    assert h.err("SPOP", "s", "-1") == "ERR value is out of range, must be positive"
    assert h.err("SPOP", "s", "1", "2") == "ERR syntax error"


def test_srandmember(h: Harness) -> None:
    h("SADD", "s", "a", "b", "c")
    assert h("SRANDMEMBER", "s") in (b"a", b"b", b"c")
    assert h("SRANDMEMBER", "missing") is None
    distinct = h("SRANDMEMBER", "s", "2")
    assert len(set(distinct)) == 2
    assert sorted(h("SRANDMEMBER", "s", "10")) == [b"a", b"b", b"c"]
    repeated = h("SRANDMEMBER", "s", "-10")
    assert len(repeated) == 10
    assert set(repeated) <= {b"a", b"b", b"c"}
    assert h("SRANDMEMBER", "s", "0") == []
    assert h("SRANDMEMBER", "missing", "5") == []
    assert h("SCARD", "s") == 3
    assert h.err("SRANDMEMBER", "s", str(-(2**63))) == "ERR value is out of range"


def test_smove(h: Harness) -> None:
    h("SADD", "src", "a", "b")
    assert h("SMOVE", "src", "dst", "a") == 1
    assert h("SMOVE", "src", "dst", "zz") == 0
    assert members(h, "dst") == [b"a"]
    assert h("SMOVE", "src", "src", "b") == 1
    assert h("SMOVE", "src", "dst", "b") == 1
    assert h("EXISTS", "src") == 0
    h("SET", "str", "x")
    assert h.err("SMOVE", "dst", "str", "a") == WRONGTYPE
    assert members(h, "dst") == [b"a", b"b"]


def test_sscan(h: Harness) -> None:
    for i in range(150):
        h("SADD", "s", f"m{i}")
    seen: list[bytes] = []
    cursor = b"0"
    while True:
        cursor, chunk = h("SSCAN", "s", cursor, "MATCH", "m1*", "COUNT", "15")
        seen.extend(chunk)
        if cursor == b"0":
            break
    expected = {f"m{i}".encode() for i in range(150) if str(i).startswith("1")}
    assert set(seen) == expected
    assert h("SSCAN", "missing", "0") == [b"0", []]


@pytest.mark.parametrize(
    "cmd",
    [
        ("SADD", "str", "a"),
        ("SREM", "str", "a"),
        ("SMEMBERS", "str"),
        ("SISMEMBER", "str", "a"),
        ("SCARD", "str"),
        ("SPOP", "str"),
        ("SRANDMEMBER", "str"),
        ("SSCAN", "str", "0"),
        ("SMOVE", "str", "x", "a"),
    ],
)
def test_set_commands_reject_strings(h: Harness, cmd: tuple[str, ...]) -> None:
    h("SET", "str", "x")
    assert h.err(*cmd) == WRONGTYPE
