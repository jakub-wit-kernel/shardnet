# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.resp import encode

from .conftest import Harness

WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


def test_hset_hget_hgetall(h: Harness) -> None:
    assert h("HSET", "h", "a", "1", "b", "2") == 2
    assert h("HSET", "h", "a", "10", "c", "3") == 1
    assert h("HGET", "h", "a") == b"10"
    assert h("HGET", "h", "zz") is None
    assert h("HGET", "missing", "a") is None
    assert h("HGETALL", "h") == {b"a": b"10", b"b": b"2", b"c": b"3"}
    assert h("HGETALL", "missing") == {}
    assert h.err("HSET", "h", "a", "1", "b") == (
        "ERR wrong number of arguments for 'hset' command"
    )


def test_hgetall_encodes_per_protocol(h: Harness) -> None:
    h("HSET", "h", "f", "v")
    reply = h("HGETALL", "h")
    assert encode(reply, 2) == b"*2\r\n$1\r\nf\r\n$1\r\nv\r\n"
    assert encode(reply, 3) == b"%1\r\n$1\r\nf\r\n$1\r\nv\r\n"


def test_hmset_hmget(h: Harness) -> None:
    assert h("HMSET", "h", "a", "1", "b", "2") == b"OK"
    assert h("HMGET", "h", "a", "x", "b") == [b"1", None, b"2"]
    assert h("HMGET", "missing", "a") == [None]


def test_hsetnx(h: Harness) -> None:
    assert h("HSETNX", "h", "f", "1") == 1
    assert h("HSETNX", "h", "f", "2") == 0
    assert h("HGET", "h", "f") == b"1"


def test_hdel_hlen_hexists(h: Harness) -> None:
    h("HSET", "h", "a", "1", "b", "2")
    assert h("HLEN", "h") == 2
    assert h("HEXISTS", "h", "a") == 1
    assert h("HDEL", "h", "a", "zz") == 1
    assert h("HEXISTS", "h", "a") == 0
    assert h("HDEL", "h", "b") == 1
    assert h("EXISTS", "h") == 0
    assert h("HDEL", "h", "b") == 0
    assert h("HLEN", "h") == 0


def test_hkeys_hvals_hstrlen(h: Harness) -> None:
    h("HSET", "h", "a", "x", "b", "yyy")
    assert sorted(h("HKEYS", "h")) == [b"a", b"b"]
    assert sorted(h("HVALS", "h")) == [b"x", b"yyy"]
    assert h("HSTRLEN", "h", "b") == 3
    assert h("HSTRLEN", "h", "zz") == 0
    assert h("HKEYS", "missing") == []
    assert h("HVALS", "missing") == []


def test_hincrby(h: Harness) -> None:
    assert h("HINCRBY", "h", "n", "5") == 5
    assert h("HINCRBY", "h", "n", "-7") == -2
    h("HSET", "h", "s", "abc", "big", str(2**63 - 1))
    assert h.err("HINCRBY", "h", "s", "1") == "ERR hash value is not an integer"
    assert h.err("HINCRBY", "h", "big", "1") == (
        "ERR increment or decrement would overflow"
    )
    assert h.err("HINCRBY", "h", "n", "x") == (
        "ERR value is not an integer or out of range"
    )


def test_hincrbyfloat(h: Harness) -> None:
    logged: list[list[bytes]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    assert h("HINCRBYFLOAT", "h", "f", "10.5") == b"10.5"
    assert h("HINCRBYFLOAT", "h", "f", "0.25") == b"10.75"
    assert logged[-1] == [b"HSET", b"h", b"f", b"10.75"]
    h("HSET", "h", "s", "abc")
    assert h.err("HINCRBYFLOAT", "h", "s", "1") == "ERR hash value is not a float"
    assert h.err("HINCRBYFLOAT", "h", "f", "inf") == (
        "ERR increment would produce NaN or Infinity"
    )
    assert h.err("HINCRBYFLOAT", "h", "f", "nan") == "ERR value is not a valid float"


def hscan_all(h: Harness, *opts: str) -> list[bytes]:
    out: list[bytes] = []
    cursor = b"0"
    while True:
        cursor, chunk = h("HSCAN", "h", cursor, *opts)
        out.extend(chunk)
        if cursor == b"0":
            return out


def test_hscan(h: Harness) -> None:
    for i in range(200):
        h("HSET", "h", f"f{i}", f"v{i}")
    flat = hscan_all(h, "COUNT", "20")
    pairs = dict(zip(flat[::2], flat[1::2], strict=True))
    assert pairs == {f"f{i}".encode(): f"v{i}".encode() for i in range(200)}
    matched = hscan_all(h, "MATCH", "f1?")
    assert sorted(matched[::2]) == sorted(f"f{i}".encode() for i in range(10, 20))
    names = hscan_all(h, "MATCH", "f19*", "NOVALUES")
    assert sorted(names) == sorted(f"f{i}".encode() for i in [19, *range(190, 200)])
    assert h("HSCAN", "missing", "0") == [b"0", []]
    assert h.err("HSCAN", "h", "0", "TYPE", "string") == "ERR syntax error"


def test_small_hash_scans_in_one_call(h: Harness) -> None:
    h("HSET", "h", "a", "1", "b", "2")
    cursor, flat = h("HSCAN", "h", "0")
    assert cursor == b"0"
    assert sorted(flat) == [b"1", b"2", b"a", b"b"]


@pytest.mark.parametrize(
    "cmd",
    [
        ("HSET", "s", "f", "v"),
        ("HGET", "s", "f"),
        ("HMGET", "s", "f"),
        ("HDEL", "s", "f"),
        ("HGETALL", "s"),
        ("HLEN", "s"),
        ("HEXISTS", "s", "f"),
        ("HINCRBY", "s", "f", "1"),
        ("HINCRBYFLOAT", "s", "f", "1"),
        ("HKEYS", "s"),
        ("HSETNX", "s", "f", "v"),
        ("HSTRLEN", "s", "f"),
        ("HSCAN", "s", "0"),
    ],
)
def test_hash_commands_reject_strings(h: Harness, cmd: tuple[str, ...]) -> None:
    h("SET", "s", "x")
    assert h.err(*cmd) == WRONGTYPE
