# SPDX-License-Identifier: Apache-2.0
"""Record batches: the unit of storage, replication on the wire and CRC.

Producers send batches, the broker appends them to the log unchanged
apart from the base offset, and fetches return them byte for byte. One
format therefore serves the wire and the disk::

    offset  size  field
         0     8  base_offset        assigned by the broker on append
         8     4  batch_length       bytes after this field
        12     4  crc                CRC-32 of every byte after this field
        16     1  format             batch format version (1)
        17     1  attributes         reserved, must be 0
        18     4  last_offset_delta  offset of the last record - base_offset
        22     8  first_timestamp    milliseconds since the epoch
        30     8  max_timestamp
        38     4  record_count
        42     .  records

The base offset sits outside the CRC so that assigning offsets does not
require recomputing the checksum. Each record is::

    varint length, int8 attributes, varint timestamp_delta,
    varint offset_delta, varint key_length (-1 = null), key,
    varint value_length (-1 = null), value, varint header_count,
    then per header: varint key_length, UTF-8 key,
                     varint value_length (-1 = null), value
"""

from __future__ import annotations

import struct
import zlib
from collections.abc import Iterator, Sequence
from dataclasses import dataclass

from .errors import ErrorCode, MQError
from .wire import DecodeError, Reader, Writer

__all__ = [
    "BATCH_HEADER_SIZE",
    "LOG_OVERHEAD",
    "BatchHeader",
    "Header",
    "Record",
    "build_batch",
    "decode_batch",
    "iter_batches",
    "read_header",
    "verify_crc",
    "with_base_offset",
]

FORMAT_VERSION = 1
# base_offset + batch_length: the prefix that frames a batch in a log.
LOG_OVERHEAD = 12
_HEADER = struct.Struct(">qiIbbiqqi")
BATCH_HEADER_SIZE = _HEADER.size
_CRC_START = 16
_BASE_OFFSET = struct.Struct(">q")

Header = tuple[str, bytes | None]


@dataclass(frozen=True, slots=True)
class Record:
    """One message. ``offset`` is absolute once the batch has been appended."""

    offset: int
    timestamp: int
    key: bytes | None
    value: bytes | None
    headers: tuple[Header, ...] = ()


@dataclass(frozen=True, slots=True)
class BatchHeader:
    """The fixed-size prefix of a batch, parsed without reading the records."""

    base_offset: int
    batch_length: int
    crc: int
    format: int
    attributes: int
    last_offset_delta: int
    first_timestamp: int
    max_timestamp: int
    record_count: int

    @property
    def size(self) -> int:
        """Total size of the batch in bytes, including the log overhead."""
        return LOG_OVERHEAD + self.batch_length

    @property
    def last_offset(self) -> int:
        return self.base_offset + self.last_offset_delta

    @property
    def next_offset(self) -> int:
        return self.last_offset + 1


def _corrupt(message: str) -> MQError:
    return MQError(ErrorCode.CORRUPT_MESSAGE, message)


def read_header(data: bytes | bytearray | memoryview, pos: int = 0) -> BatchHeader:
    """Parse and sanity-check the header at ``pos`` (the CRC is not verified)."""
    if len(data) - pos < BATCH_HEADER_SIZE:
        raise _corrupt("truncated batch header")
    header = BatchHeader(*_HEADER.unpack_from(data, pos))
    if header.batch_length < BATCH_HEADER_SIZE - LOG_OVERHEAD:
        raise _corrupt(f"batch length {header.batch_length} is too small")
    if header.format != FORMAT_VERSION:
        raise _corrupt(f"unknown batch format {header.format}")
    if header.attributes != 0:
        raise _corrupt(f"unsupported batch attributes {header.attributes}")
    if header.record_count <= 0 or header.last_offset_delta != header.record_count - 1:
        raise _corrupt("record count does not match the offset range")
    return header


def verify_crc(
    data: bytes | bytearray | memoryview, header: BatchHeader, pos: int = 0
) -> None:
    """Raise ``CORRUPT_MESSAGE`` unless the batch at ``pos`` matches its CRC."""
    end = pos + header.size
    if len(data) < end:
        raise _corrupt("truncated batch")
    if zlib.crc32(memoryview(data)[pos + _CRC_START : end]) != header.crc:
        raise _corrupt(f"CRC mismatch in batch at offset {header.base_offset}")


def build_batch(
    records: Sequence[tuple[bytes | None, bytes | None, Sequence[Header], int]],
    base_offset: int = 0,
) -> bytes:
    """Encode ``(key, value, headers, timestamp)`` tuples as one batch."""
    if not records:
        raise ValueError("a batch needs at least one record")
    first_ts = records[0][3]
    max_ts = max(r[3] for r in records)
    body = Writer()
    for delta, (key, value, headers, timestamp) in enumerate(records):
        rec = Writer()
        rec.int8(0)
        rec.varint(timestamp - first_ts)
        rec.varint(delta)
        _write_varbytes(rec, key)
        _write_varbytes(rec, value)
        rec.varint(len(headers))
        for hkey, hvalue in headers:
            _write_varbytes(rec, hkey.encode())
            _write_varbytes(rec, hvalue)
        body.varint(len(rec))
        body.raw(rec.buf)
    tail = struct.pack(
        ">bbiqqi", FORMAT_VERSION, 0, len(records) - 1, first_ts, max_ts, len(records)
    )
    covered = tail + body.getvalue()
    head = struct.pack(">qiI", base_offset, len(covered) + 4, zlib.crc32(covered))
    return head + covered


def with_base_offset(batch: bytes, base_offset: int) -> bytes:
    """The same batch with a new base offset; the CRC stays valid."""
    return _BASE_OFFSET.pack(base_offset) + batch[_BASE_OFFSET.size :]


def decode_batch(data: bytes | bytearray | memoryview, pos: int = 0) -> list[Record]:
    """Verify and decode the batch at ``pos`` into records."""
    header = read_header(data, pos)
    verify_crc(data, header, pos)
    reader = Reader(data, pos + BATCH_HEADER_SIZE, pos + header.size)
    records: list[Record] = []
    try:
        for expected in range(header.record_count):
            length = reader.varint()
            if length <= 0 or length > reader.remaining:
                raise _corrupt(f"invalid record length {length}")
            rec = Reader(reader.view(length))
            rec.int8()
            ts = header.first_timestamp + rec.varint()
            delta = rec.varint()
            if delta != expected:
                raise _corrupt(f"record offset delta {delta}, expected {expected}")
            key = _read_varbytes(rec)
            value = _read_varbytes(rec)
            count = rec.varint()
            if count < 0 or count > rec.remaining:
                raise _corrupt(f"invalid header count {count}")
            headers: list[Header] = []
            for _ in range(count):
                hkey = _read_varbytes(rec)
                if hkey is None:
                    raise _corrupt("null header key")
                headers.append((hkey.decode(), _read_varbytes(rec)))
            rec.expect_end()
            records.append(
                Record(header.base_offset + delta, ts, key, value, tuple(headers))
            )
        reader.expect_end()
    except (DecodeError, UnicodeDecodeError) as e:
        raise _corrupt(f"malformed record: {e}") from None
    return records


def iter_batches(
    data: bytes | bytearray | memoryview,
) -> Iterator[tuple[BatchHeader, memoryview]]:
    """Split concatenated batches, verifying each CRC.

    Raises ``CORRUPT_MESSAGE`` on the first damaged or truncated batch.
    """
    view = memoryview(data)
    pos = 0
    while pos < len(view):
        header = read_header(view, pos)
        verify_crc(view, header, pos)
        yield header, view[pos : pos + header.size]
        pos += header.size


def _write_varbytes(w: Writer, value: bytes | None) -> None:
    if value is None:
        w.varint(-1)
    else:
        w.varint(len(value))
        w.raw(value)


def _read_varbytes(r: Reader) -> bytes | None:
    n = r.varint()
    if n == -1:
        return None
    if n < 0:
        raise DecodeError(f"invalid length {n}")
    return r.raw(n)
