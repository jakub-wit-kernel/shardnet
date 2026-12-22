# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import math
import random
from typing import Any

import pytest

from shardnet.common.errors import ProtocolError
from shardnet.kv.parser import NEED_MORE, RespParser
from shardnet.kv.resp import (
    Attributed,
    BigNumber,
    Push,
    ReplyError,
    RespSet,
    SimpleString,
    VerbatimString,
    encode,
)

SAMPLES: list[Any] = [
    None,
    SimpleString(b"OK"),
    b"",
    b"bulk\r\nwith crlf",
    0,
    -(2**63),
    2**63 - 1,
    True,
    False,
    1.25,
    float("-inf"),
    BigNumber(2**100),
    ReplyError("ERR something"),
    ReplyError("ERR multi\nline"),
    VerbatimString("mkd", b"# hi"),
    [],
    [b"a", [b"b", [1, [None]]]],
    {b"k": [1, 2], b"z": {}},
    RespSet([b"x", b"y"]),
    Push([b"message", b"ch", b"payload"]),
]


def parse_all(data: bytes, **kwargs: Any) -> list[Any]:
    p = RespParser(**kwargs)
    p.feed(data)
    return list(p)


@pytest.mark.parametrize("value", SAMPLES, ids=repr)
def test_round_trip_resp3(value: Any) -> None:
    assert parse_all(encode(value, 3)) == [value]


def test_types_are_preserved() -> None:
    values = parse_all(b"".join(encode(v, 3) for v in SAMPLES))
    for got, want in zip(values, SAMPLES, strict=True):
        assert type(got) is type(want)


@pytest.mark.parametrize("value", SAMPLES, ids=repr)
def test_every_split_point(value: Any) -> None:
    data = encode(value, 3)
    for cut in range(len(data) + 1):
        p = RespParser()
        p.feed(data[:cut])
        first = p.gets()
        if first is not NEED_MORE:
            assert cut == len(data)
            assert first == value
            continue
        p.feed(data[cut:])
        assert p.gets() == value
        assert p.gets() is NEED_MORE
        assert p.idle


def test_random_fragmentation_of_a_long_stream() -> None:
    rng = random.Random(7)
    values = [rng.choice(SAMPLES) for _ in range(300)]
    data = b"".join(encode(v, 3) for v in values)
    p = RespParser()
    out: list[Any] = []
    pos = 0
    while pos < len(data):
        step = rng.randint(1, 40)
        p.feed(data[pos : pos + step])
        pos += step
        out.extend(p)
    assert out == values


def test_byte_at_a_time() -> None:
    data = encode([b"x" * 100, {b"a": RespSet([1.5])}], 3)
    p = RespParser()
    got: list[Any] = []
    for i in range(len(data)):
        p.feed(data[i : i + 1])
        got.extend(p)
    assert got == [[b"x" * 100, {b"a": [1.5]}]]


def test_nan_double() -> None:
    (value,) = parse_all(b",nan\r\n")
    assert math.isnan(value)


def test_resp2_nulls() -> None:
    assert parse_all(b"$-1\r\n*-1\r\n") == [None, None]


def test_attributes_are_dropped_or_kept() -> None:
    data = b"|1\r\n+ttl\r\n:5\r\n*1\r\n:1\r\n"
    assert parse_all(data) == [[1]]
    assert parse_all(data, keep_attributes=True) == [
        Attributed([1], {SimpleString(b"ttl"): 5})
    ]


def test_attribute_inside_aggregate() -> None:
    data = b"*2\r\n|1\r\n+a\r\n+b\r\n:1\r\n:2\r\n"
    assert parse_all(data) == [[1, 2]]


def test_unhashable_map_keys_become_tuples() -> None:
    data = b"%1\r\n*2\r\n:1\r\n:2\r\n+v\r\n"
    assert parse_all(data) == [{(1, 2): SimpleString(b"v")}]


@pytest.mark.parametrize(
    "data",
    [
        b"?x\r\n",
        b"\r\n",
        b":12a\r\n",
        b":99999999999999999999\r\n",
        b"$-2\r\n",
        b"$3\r\nabcd\r\n",
        b"*-5\r\n",
        b"%-1\r\n",
        b"#x\r\n",
        b",1.2.3\r\n",
        b"_x\r\n",
        b"=3\r\ntxt\r\n",
        b"(1.5\r\n",
    ],
)
def test_malformed_input_raises(data: bytes) -> None:
    p = RespParser()
    p.feed(data)
    with pytest.raises(ProtocolError):
        p.gets()


def test_error_poisons_the_parser() -> None:
    p = RespParser()
    p.feed(b"?\r\n")
    with pytest.raises(ProtocolError):
        p.gets()
    p.feed(b"+OK\r\n")
    with pytest.raises(ProtocolError):
        p.gets()


def test_buffered_counts_unconsumed_bytes() -> None:
    p = RespParser()
    p.feed(b"+OK\r\n$5\r\nab")
    assert p.gets() == SimpleString(b"OK")
    assert p.gets() is NEED_MORE
    assert not p.idle
    p.feed(b"cde\r\n")
    assert p.gets() == b"abcde"
    assert p.buffered == 0
