# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.mq.wire import DecodeError, Reader, Writer, varint_size


def test_fixed_width_round_trip() -> None:
    w = Writer()
    w.int8(-5)
    w.uint8(250)
    w.int16(-300)
    w.uint16(65000)
    w.int32(-(2**31))
    w.uint32(2**32 - 1)
    w.int64(2**63 - 1)
    w.boolean(True)
    r = Reader(w.getvalue())
    assert r.int8() == -5
    assert r.uint8() == 250
    assert r.int16() == -300
    assert r.uint16() == 65000
    assert r.int32() == -(2**31)
    assert r.uint32() == 2**32 - 1
    assert r.int64() == 2**63 - 1
    assert r.boolean() is True
    r.expect_end()


@pytest.mark.parametrize(
    "value", [0, 1, -1, 63, -64, 64, 300, -300, 2**31, -(2**63), 2**63 - 1]
)
def test_varint_round_trip(value: int) -> None:
    w = Writer()
    w.varint(value)
    assert len(w) == varint_size(value)
    r = Reader(w.getvalue())
    assert r.varint() == value
    r.expect_end()


def test_varint_rejects_out_of_range_and_overlong() -> None:
    with pytest.raises(ValueError, match="int64"):
        Writer().varint(2**63)
    with pytest.raises(DecodeError, match="10 bytes"):
        Reader(b"\xff" * 11).varint()


def test_strings_and_bytes_with_nulls() -> None:
    w = Writer()
    w.string("héllo")
    w.string(None)
    w.bytes_(b"\x00\x01")
    w.bytes_(None)
    w.bytes_(b"")
    r = Reader(w.getvalue())
    assert r.string() == "héllo"
    assert r.string() is None
    assert r.bytes_() == b"\x00\x01"
    assert r.bytes_() is None
    assert r.bytes_() == b""


def test_string_too_long_is_refused() -> None:
    with pytest.raises(ValueError, match="32767"):
        Writer().string("x" * 40000)


def test_invalid_utf8_is_a_decode_error() -> None:
    with pytest.raises(DecodeError, match="UTF-8"):
        Reader(b"\x00\x02\xff\xfe").string()


@pytest.mark.parametrize("prefix", [b"\xff\xfe", b"\x00\x09abc"])
def test_bad_string_lengths(prefix: bytes) -> None:
    with pytest.raises(DecodeError):
        Reader(prefix).string()


def test_negative_bytes_length() -> None:
    with pytest.raises(DecodeError, match="invalid bytes length"):
        Reader(b"\xff\xff\xff\xfe").bytes_()


def test_array_round_trip() -> None:
    w = Writer()
    w.array([1, 2, 3], w.int32)
    r = Reader(w.getvalue())
    assert r.array(r.int32) == [1, 2, 3]


def test_array_count_cannot_exceed_remaining_bytes() -> None:
    w = Writer()
    w.int32(1_000_000_000)
    w.int8(1)
    r = Reader(w.getvalue())
    with pytest.raises(DecodeError, match="exceeds"):
        r.array(r.int8)
    with pytest.raises(DecodeError, match="invalid array length"):
        Reader(b"\xff\xff\xff\xff").array(Reader(b"").int8)


def test_reader_window_and_truncation() -> None:
    r = Reader(b"\x00\x01\x02\x03", pos=1, end=3)
    assert r.remaining == 2
    assert bytes(r.view(2)) == b"\x01\x02"
    with pytest.raises(DecodeError, match="need 1 bytes"):
        r.int8()


def test_expect_end_reports_trailing_bytes() -> None:
    r = Reader(b"\x00\x00")
    r.int8()
    with pytest.raises(DecodeError, match="trailing"):
        r.expect_end()


def test_invalid_boolean() -> None:
    with pytest.raises(DecodeError, match="boolean"):
        Reader(b"\x02").boolean()
