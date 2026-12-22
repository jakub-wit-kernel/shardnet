# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import math
import random
import re
from typing import Any

import pytest

from shardnet.common.errors import ProtocolError
from shardnet.kv.parser import NEED_MORE, RespParser, split_args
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


def requests(data: bytes) -> list[Any]:
    return parse_all(data, requests=True)


def test_request_arrays_of_bulk_strings() -> None:
    data = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n*1\r\n$4\r\nPING\r\n"
    assert requests(data) == [[b"GET", b"k"], [b"PING"]]


def test_request_mode_skips_empty_multibulk() -> None:
    assert requests(b"*0\r\n*-1\r\n*1\r\n$4\r\nPING\r\n") == [[b"PING"]]


def test_inline_commands() -> None:
    data = b'SET k "hello world"\r\nGET k\n\r\n  \nPING\r\n'
    assert requests(data) == [[b"SET", b"k", b"hello world"], [b"GET", b"k"], [b"PING"]]


def test_inline_and_multibulk_interleave_with_splits() -> None:
    data = b"PING\r\n*1\r\n$4\r\nPING\r\nECHO x\r\n"
    for cut in range(len(data) + 1):
        p = RespParser(requests=True)
        p.feed(data[:cut])
        got = list(p)
        p.feed(data[cut:])
        got.extend(p)
        assert got == [[b"PING"], [b"PING"], [b"ECHO", b"x"]]


@pytest.mark.parametrize(
    ("data", "message"),
    [
        (b"*1\r\n:1\r\n", "expected '$', got ':'"),
        (b"*1\r\n$-1\r\n", "invalid bulk length"),
        (b"*x\r\n", "invalid multibulk length"),
        (b'SET "unterminated\r\n', "unbalanced quotes"),
    ],
)
def test_malformed_requests(data: bytes, message: str) -> None:
    p = RespParser(requests=True)
    p.feed(data)
    with pytest.raises(ProtocolError, match=re.escape(message)):
        p.gets()


@pytest.mark.parametrize(
    ("line", "args"),
    [
        (b"", []),
        (b"  a  b ", [b"a", b"b"]),
        (b'"a b" c', [b"a b", b"c"]),
        (b'"\\x41\\n\\t\\"q\\\\"', [b'A\n\t"q\\']),
        (b"'it\\'s' x", [b"it's", b"x"]),
        (b"'\\n'", [b"\\n"]),
        (b'foo"bar baz"', [b"foobar baz"]),
        (b'"\\xZZ"', [b"xZZ"]),
        (b'""', [b""]),
    ],
)
def test_split_args(line: bytes, args: list[bytes]) -> None:
    assert split_args(line) == args


@pytest.mark.parametrize("line", [b'"abc', b"'abc", b'"a"b', b"'a'b"])
def test_split_args_rejects_bad_quotes(line: bytes) -> None:
    with pytest.raises(ValueError, match="quote"):
        split_args(line)


def expect_error(parser: RespParser, data: bytes, message: str) -> None:
    parser.feed(data)
    with pytest.raises(ProtocolError, match=re.escape(message)):
        parser.gets()


def test_bulk_length_limit() -> None:
    p = RespParser(max_bulk_len=10)
    p.feed(b"$10\r\n0123456789\r\n")
    assert p.gets() == b"0123456789"
    expect_error(p, b"$11\r\n", "invalid bulk length")
    expect_error(RespParser(max_bulk_len=4), b"!5\r\n", "invalid bulk length")


def test_request_bulk_length_limit() -> None:
    p = RespParser(requests=True, max_bulk_len=3)
    expect_error(p, b"*1\r\n$4\r\n", "invalid bulk length")


def test_multibulk_length_limit() -> None:
    expect_error(RespParser(max_multibulk_len=2), b"*3\r\n", "invalid multibulk length")
    expect_error(RespParser(max_multibulk_len=2), b"%2\r\n", "invalid multibulk length")
    p = RespParser(requests=True, max_multibulk_len=2)
    expect_error(p, b"*3\r\n", "invalid multibulk length")


def test_depth_limit() -> None:
    p = RespParser(max_depth=3)
    p.feed(b"*1\r\n*1\r\n*1\r\n:1\r\n")
    assert p.gets() == [[[1]]]
    expect_error(p, b"*1\r\n*1\r\n*1\r\n*1\r\n", "nesting too deep")


def test_chained_attributes_hit_the_depth_limit() -> None:
    expect_error(RespParser(max_depth=4), b"|0\r\n" * 10, "nesting too deep")


def test_empty_aggregates_do_not_count_towards_depth() -> None:
    p = RespParser(max_depth=1)
    p.feed(b"*1\r\n*0\r\n")
    assert p.gets() == [[]]


def test_line_length_limit_without_terminator() -> None:
    p = RespParser(max_line_len=8)
    p.feed(b"+1234567")
    assert p.gets() is NEED_MORE
    expect_error(p, b"89", "too big line")


def test_line_length_limit_with_terminator() -> None:
    expect_error(RespParser(max_line_len=4), b"+123456\r\n", "too big line")


def test_inline_request_limit() -> None:
    p = RespParser(requests=True)
    p.feed(b"A" * 1000)
    assert p.gets() is NEED_MORE
    expect_error(p, b"A" * (64 * 1024), "too big inline request")


def test_limits_can_be_tightened_between_values() -> None:
    p = RespParser(requests=True)
    p.feed(b"*2\r\n$1\r\na\r\n$1\r\nb\r\n")
    assert p.gets() == [b"a", b"b"]
    p.max_multibulk_len = 1
    expect_error(p, b"*2\r\n", "invalid multibulk length")


def test_terminator_split_across_feeds() -> None:
    p = RespParser()
    for chunk in (b"+O", b"K\r", b"\n"):
        p.feed(chunk)
        value = p.gets()
    assert value == SimpleString(b"OK")


def test_long_line_in_small_pieces() -> None:
    p = RespParser()
    payload = b"x" * 20000
    p.feed(b"+")
    for i in range(0, len(payload), 7):
        p.feed(payload[i : i + 7])
        assert p.gets() is NEED_MORE
    p.feed(b"\r")
    assert p.gets() is NEED_MORE
    p.feed(b"\n")
    assert p.gets() == SimpleString(payload)


def test_large_bulk_payload_is_compacted() -> None:
    p = RespParser()
    data = encode([b"z" * 70000, b"tail"], 3) * 3
    p.feed(data)
    assert list(p) == [[b"z" * 70000, b"tail"]] * 3
    assert p.idle
