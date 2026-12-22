# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import struct
import zlib

import pytest

from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.records import (
    BATCH_HEADER_SIZE,
    Record,
    build_batch,
    decode_batch,
    iter_batches,
    read_header,
    with_base_offset,
)


def sample() -> bytes:
    return build_batch(
        [
            (b"k1", b"v1", [("trace", b"abc"), ("empty", None)], 1000),
            (None, b"v2", [], 1005),
            (b"k3", None, [], 999),
        ]
    )


def test_round_trip_with_headers_and_nulls() -> None:
    records = decode_batch(sample())
    assert records == [
        Record(0, 1000, b"k1", b"v1", (("trace", b"abc"), ("empty", None))),
        Record(1, 1005, None, b"v2"),
        Record(2, 999, b"k3", None),
    ]


def test_header_fields() -> None:
    data = sample()
    header = read_header(data)
    assert header.size == len(data)
    assert header.record_count == 3
    assert header.first_timestamp == 1000
    assert header.max_timestamp == 1005
    assert header.last_offset == 2
    assert header.next_offset == 3


def test_base_offset_rewrite_keeps_crc_valid() -> None:
    data = with_base_offset(sample(), 500)
    records = decode_batch(data)
    assert [r.offset for r in records] == [500, 501, 502]
    assert read_header(data).base_offset == 500


def test_empty_batch_is_refused() -> None:
    with pytest.raises(ValueError, match="at least one"):
        build_batch([])


def test_flipped_byte_fails_crc() -> None:
    data = bytearray(sample())
    data[-3] ^= 0x40
    with pytest.raises(MQError) as info:
        decode_batch(bytes(data))
    assert info.value.code is ErrorCode.CORRUPT_MESSAGE
    assert "CRC" in info.value.message


def test_truncated_batch() -> None:
    data = sample()
    with pytest.raises(MQError, match="truncated batch"):
        decode_batch(data[:-1])
    with pytest.raises(MQError, match="truncated batch header"):
        read_header(data[: BATCH_HEADER_SIZE - 1])


@pytest.mark.parametrize(
    ("offset", "fmt", "value", "message"),
    [
        (8, ">i", 4, "too small"),
        (16, ">b", 7, "unknown batch format"),
        (17, ">b", 1, "attributes"),
        (38, ">i", 0, "record count"),
    ],
)
def test_header_validation(offset: int, fmt: str, value: int, message: str) -> None:
    data = bytearray(sample())
    struct.pack_into(fmt, data, offset, value)
    with pytest.raises(MQError, match=message):
        read_header(bytes(data))


def test_iter_batches_splits_concatenation() -> None:
    a = with_base_offset(sample(), 0)
    b = with_base_offset(build_batch([(None, b"x", [], 5)]), 3)
    seen = [(h.base_offset, bytes(v)) for h, v in iter_batches(a + b)]
    assert seen == [(0, a), (3, b)]


def test_iter_batches_stops_at_damage() -> None:
    a = sample()
    it = iter_batches(a + a[:20])
    next(it)
    with pytest.raises(MQError, match="truncated"):
        next(it)


def _forge(records_body: bytes, count: int) -> bytes:
    """A batch with a valid CRC around hand-made record bytes."""
    tail = struct.pack(">bbiqqi", 1, 0, count - 1, 0, 0, count) + records_body
    return struct.pack(">qiI", 0, len(tail) + 4, zlib.crc32(tail)) + tail


@pytest.mark.parametrize(
    "body",
    [
        b"\x7f",  # record length larger than what is left
        b"\x02\x00\x00",  # record body too short for its fields
        b"\x0c\x00\x00\x02\x01\x01\x00",  # wrong offset delta
    ],
)
def test_malformed_records_with_valid_crc(body: bytes) -> None:
    with pytest.raises(MQError) as info:
        decode_batch(_forge(body, 1))
    assert info.value.code is ErrorCode.CORRUPT_MESSAGE
