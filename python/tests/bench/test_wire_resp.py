# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import collections

import pytest

from shardnet.bench.wire.base import ProtocolError
from shardnet.bench.wire.resp import RespCodec, RespParser, encode_command


def test_encode_command() -> None:
    assert encode_command("SET", b"k", "vv") == (
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\nvv\r\n"
    )


def test_ping_only() -> None:
    codec = RespCodec({"ping": 1})
    assert codec.request() == encode_command("PING")
    assert codec.burst(2) == encode_command("PING") * 2


def test_get_and_set_use_the_key_space() -> None:
    codec = RespCodec({"get": 1, "set": 1}, keyspace=3, value_size=4, seed=1)
    seen = collections.Counter()
    for _ in range(200):
        req = codec.request()
        parts = req.split(b"\r\n")
        seen[parts[2]] += 1
        assert parts[4] in (b"bench:0", b"bench:1", b"bench:2")
        if parts[2] == b"SET":
            assert parts[6] == b"vvvv"
    assert 60 < seen[b"GET"] < 140
    assert seen[b"GET"] + seen[b"SET"] == 200


def test_mix_follows_weights() -> None:
    codec = RespCodec({"get": 9, "set": 1, "ping": 0}, seed=7)
    ops = collections.Counter(codec.request().split(b"\r\n")[2] for _ in range(2000))
    assert b"PING" not in ops
    assert 0.85 < ops[b"GET"] / 2000 < 0.95


def test_same_seed_same_requests() -> None:
    a = RespCodec({"get": 1, "set": 1}, seed=3)
    b = RespCodec({"get": 1, "set": 1}, seed=3)
    assert [a.request() for _ in range(20)] == [b.request() for _ in range(20)]


@pytest.mark.parametrize("mix", [{}, {"get": 0}, {"del": 1}])
def test_bad_mix(mix: dict[str, int]) -> None:
    with pytest.raises(ValueError, match="mix"):
        RespCodec(mix)


def test_bad_keyspace() -> None:
    with pytest.raises(ValueError, match="keyspace"):
        RespCodec({"get": 1}, keyspace=0)


def test_reply_types() -> None:
    data = (
        b"+PONG\r\n-ERR nope\r\n:42\r\n$3\r\nabc\r\n$-1\r\n"
        b"*2\r\n$1\r\na\r\n:1\r\n*-1\r\n_\r\n*0\r\n$0\r\n\r\n"
    )
    assert RespParser().feed(data) == [
        "ok",
        "err",
        "int",
        "bulk",
        "nil",
        "array",
        "nil",
        "nil",
        "array",
        "bulk",
    ]


def test_replies_split_at_every_byte() -> None:
    data = b"+OK\r\n$5\r\nhello\r\n*2\r\n*1\r\n+x\r\n$2\r\nab\r\n:7\r\n"
    parser = RespParser()
    out: list[str] = []
    for i in range(len(data)):
        out += parser.feed(data[i : i + 1])
    assert out == ["ok", "bulk", "array", "int"]


def test_bulk_with_crlf_inside() -> None:
    assert RespParser().feed(b"$4\r\na\r\nb\r\n") == ["bulk"]


@pytest.mark.parametrize(
    ("data", "match"),
    [
        (b"?x\r\n", "type byte"),
        (b":abc\r\n", "length"),
        (b"$x\r\n", "length"),
        (b"$-2\r\n", "out of range"),
        (b"*-5\r\n", "out of range"),
        (b"$3\r\nabcde\r\n", "CRLF"),
        (b"+" + b"a" * 70_000, "too long"),
    ],
)
def test_malformed_replies(data: bytes, match: str) -> None:
    with pytest.raises(ProtocolError, match=match):
        RespParser().feed(data)


def test_limits() -> None:
    with pytest.raises(ProtocolError, match="bulk length"):
        RespParser(max_bulk=10).feed(b"$11\r\n")
    with pytest.raises(ProtocolError, match="array length"):
        RespParser(max_elements=2).feed(b"*3\r\n")
    with pytest.raises(ProtocolError, match="nested"):
        RespParser().feed(b"*1\r\n" * 9 + b":1\r\n")
