# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from typing import Any

import pytest

from shardnet.kv.resp import (
    NULL_ARRAY,
    Attributed,
    BigNumber,
    Push,
    ReplyError,
    RespSet,
    SimpleString,
    VerbatimString,
    encode,
    encode_command,
    format_double,
)


@pytest.mark.parametrize(
    ("value", "resp2", "resp3"),
    [
        (None, b"$-1\r\n", b"_\r\n"),
        (NULL_ARRAY, b"*-1\r\n", b"_\r\n"),
        (SimpleString(b"OK"), b"+OK\r\n", b"+OK\r\n"),
        (b"", b"$0\r\n\r\n", b"$0\r\n\r\n"),
        (b"a\r\nb", b"$4\r\na\r\nb\r\n", b"$4\r\na\r\nb\r\n"),
        ("hé", b"$3\r\nh\xc3\xa9\r\n", b"$3\r\nh\xc3\xa9\r\n"),
        (42, b":42\r\n", b":42\r\n"),
        (-7, b":-7\r\n", b":-7\r\n"),
        (True, b":1\r\n", b"#t\r\n"),
        (False, b":0\r\n", b"#f\r\n"),
        (1.5, b"$3\r\n1.5\r\n", b",1.5\r\n"),
        (float("inf"), b"$3\r\ninf\r\n", b",inf\r\n"),
        (2**64, b"$20\r\n18446744073709551616\r\n", b"(18446744073709551616\r\n"),
        (BigNumber(5), b"$1\r\n5\r\n", b"(5\r\n"),
        (ReplyError("ERR bad"), b"-ERR bad\r\n", b"-ERR bad\r\n"),
        ([], b"*0\r\n", b"*0\r\n"),
        (
            [b"a", 1, None],
            b"*3\r\n$1\r\na\r\n:1\r\n$-1\r\n",
            b"*3\r\n$1\r\na\r\n:1\r\n_\r\n",
        ),
        ({b"k": 1}, b"*2\r\n$1\r\nk\r\n:1\r\n", b"%1\r\n$1\r\nk\r\n:1\r\n"),
        (RespSet([b"x"]), b"*1\r\n$1\r\nx\r\n", b"~1\r\n$1\r\nx\r\n"),
        (Push([b"m"]), b"*1\r\n$1\r\nm\r\n", b">1\r\n$1\r\nm\r\n"),
        (
            VerbatimString("txt", b"hi"),
            b"$2\r\nhi\r\n",
            b"=6\r\ntxt:hi\r\n",
        ),
        (
            Attributed(b"v", {b"ttl": 3}),
            b"$1\r\nv\r\n",
            b"|1\r\n$3\r\nttl\r\n:3\r\n$1\r\nv\r\n",
        ),
    ],
)
def test_encode_each_type(value: Any, resp2: bytes, resp3: bytes) -> None:
    assert encode(value, 2) == resp2
    assert encode(value, 3) == resp3


def test_python_sets_encode_as_resp3_sets() -> None:
    assert encode({b"a"}, 3) == b"~1\r\n$1\r\na\r\n"
    assert encode(frozenset(), 2) == b"*0\r\n"


def test_nested_aggregates() -> None:
    assert encode([[1, [b"x"]], {}], 3) == b"*2\r\n*2\r\n:1\r\n*1\r\n$1\r\nx\r\n%0\r\n"


def test_multiline_error_uses_blob_error_in_resp3_only() -> None:
    err = ReplyError("ERR line1\nline2")
    assert encode(err, 3) == b"!15\r\nERR line1\nline2\r\n"
    assert encode(err, 2) == b"-ERR line1 line2\r\n"


def test_simple_string_rejects_newlines() -> None:
    with pytest.raises(ValueError, match="CR or LF"):
        encode(SimpleString(b"a\nb"))


def test_unknown_type_is_rejected() -> None:
    with pytest.raises(TypeError, match="object"):
        encode(object())


def test_verbatim_format_must_be_three_chars() -> None:
    with pytest.raises(ValueError, match="three"):
        VerbatimString("text", b"")


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (3.0, b"3"),
        (-0.5, b"-0.5"),
        (0.1, b"0.1"),
        (float("-inf"), b"-inf"),
        (float("nan"), b"nan"),
        (1e20, b"1e+20"),
    ],
)
def test_format_double(value: float, text: bytes) -> None:
    assert format_double(value) == text


def test_encode_command_converts_arguments() -> None:
    assert encode_command("SET", b"k", 10, 1.5) == (
        b"*4\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\n10\r\n$3\r\n1.5\r\n"
    )
    with pytest.raises(TypeError):
        encode_command("SET", True)
    with pytest.raises(TypeError):
        encode_command("SET", object())


def test_reply_error_code_and_equality() -> None:
    err = ReplyError("WRONGTYPE Operation against a key")
    assert err.code == "WRONGTYPE"
    assert err == ReplyError("WRONGTYPE Operation against a key")
    assert len({err, ReplyError(err.message)}) == 1
    assert not NULL_ARRAY
