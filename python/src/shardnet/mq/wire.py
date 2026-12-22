# SPDX-License-Identifier: Apache-2.0
"""Bounded big-endian primitives for the binary wire and storage formats.

:class:`Writer` appends to a growing buffer; :class:`Reader` walks a
``memoryview`` without copying until a value is materialised. Every read
checks the remaining length first, so a hostile length prefix or array
count can never make the decoder allocate more than the bytes it was
actually given: an array of ``n`` elements needs at least ``n`` bytes.

Conventions: strings are UTF-8 with an ``int16`` length (``-1`` is null);
byte strings use an ``int32`` length (``-1`` is null); arrays use an
``int32`` count. Varints (used inside record batches) are zigzag-encoded
base-128, at most 10 bytes.
"""

from __future__ import annotations

import struct
from collections.abc import Callable, Sequence
from typing import TypeVar

from shardnet.common.errors import ProtocolError

__all__ = ["DecodeError", "Reader", "Writer", "varint_size"]

T = TypeVar("T")

_I8 = struct.Struct(">b")
_U8 = struct.Struct(">B")
_I16 = struct.Struct(">h")
_U16 = struct.Struct(">H")
_I32 = struct.Struct(">i")
_U32 = struct.Struct(">I")
_I64 = struct.Struct(">q")

_MAX_VARINT_BYTES = 10
_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1


class DecodeError(ProtocolError):
    """Bytes do not form a valid value of the expected shape."""


def _zigzag(value: int) -> int:
    return (value << 1) ^ (value >> 63)


def varint_size(value: int) -> int:
    """Encoded length of ``value`` as a zigzag varint."""
    n = _zigzag(value) & 0xFFFFFFFFFFFFFFFF
    size = 1
    while n >= 0x80:
        n >>= 7
        size += 1
    return size


class Writer:
    """Append-only encoder into a ``bytearray``."""

    __slots__ = ("buf",)

    def __init__(self) -> None:
        self.buf = bytearray()

    def __len__(self) -> int:
        return len(self.buf)

    def getvalue(self) -> bytes:
        return bytes(self.buf)

    def int8(self, value: int) -> None:
        self.buf += _I8.pack(value)

    def uint8(self, value: int) -> None:
        self.buf += _U8.pack(value)

    def int16(self, value: int) -> None:
        self.buf += _I16.pack(value)

    def uint16(self, value: int) -> None:
        self.buf += _U16.pack(value)

    def int32(self, value: int) -> None:
        self.buf += _I32.pack(value)

    def uint32(self, value: int) -> None:
        self.buf += _U32.pack(value)

    def int64(self, value: int) -> None:
        self.buf += _I64.pack(value)

    def boolean(self, value: bool) -> None:
        self.buf.append(1 if value else 0)

    def varint(self, value: int) -> None:
        if not _INT64_MIN <= value <= _INT64_MAX:
            raise ValueError(f"varint out of int64 range: {value}")
        n = _zigzag(value) & 0xFFFFFFFFFFFFFFFF
        while n >= 0x80:
            self.buf.append((n & 0x7F) | 0x80)
            n >>= 7
        self.buf.append(n)

    def raw(self, data: bytes | bytearray | memoryview) -> None:
        self.buf += data

    def string(self, value: str | None) -> None:
        if value is None:
            self.int16(-1)
            return
        data = value.encode()
        if len(data) > 0x7FFF:
            raise ValueError("string longer than 32767 bytes")
        self.int16(len(data))
        self.buf += data

    def bytes_(self, value: bytes | None) -> None:
        if value is None:
            self.int32(-1)
            return
        self.int32(len(value))
        self.buf += value

    def array(self, items: Sequence[T], encode: Callable[[T], None]) -> None:
        self.int32(len(items))
        for item in items:
            encode(item)


class Reader:
    """Bounds-checked decoder over a byte buffer."""

    __slots__ = ("_end", "_view", "pos")

    def __init__(
        self, data: bytes | bytearray | memoryview, pos: int = 0, end: int | None = None
    ) -> None:
        self._view = memoryview(data)
        self.pos = pos
        self._end = len(self._view) if end is None else end

    @property
    def remaining(self) -> int:
        return self._end - self.pos

    def _take(self, n: int) -> memoryview:
        if n < 0 or n > self._end - self.pos:
            raise DecodeError(
                f"need {n} bytes at offset {self.pos}, have {self._end - self.pos}"
            )
        start = self.pos
        self.pos += n
        return self._view[start : self.pos]

    def _unpack(self, st: struct.Struct) -> int:
        value: int = st.unpack(self._take(st.size))[0]
        return value

    def int8(self) -> int:
        return self._unpack(_I8)

    def uint8(self) -> int:
        return self._unpack(_U8)

    def int16(self) -> int:
        return self._unpack(_I16)

    def uint16(self) -> int:
        return self._unpack(_U16)

    def int32(self) -> int:
        return self._unpack(_I32)

    def uint32(self) -> int:
        return self._unpack(_U32)

    def int64(self) -> int:
        return self._unpack(_I64)

    def boolean(self) -> bool:
        value = self.uint8()
        if value > 1:
            raise DecodeError(f"invalid boolean {value}")
        return value == 1

    def varint(self) -> int:
        n = 0
        for i in range(_MAX_VARINT_BYTES):
            byte = self._take(1)[0]
            n |= (byte & 0x7F) << (7 * i)
            if not byte & 0x80:
                return (n >> 1) ^ -(n & 1)
        raise DecodeError("varint longer than 10 bytes")

    def raw(self, n: int) -> bytes:
        return bytes(self._take(n))

    def view(self, n: int) -> memoryview:
        """Next ``n`` bytes without copying."""
        return self._take(n)

    def string(self) -> str | None:
        n = self.int16()
        if n == -1:
            return None
        if n < 0:
            raise DecodeError(f"invalid string length {n}")
        try:
            return str(self._take(n), "utf-8")
        except UnicodeDecodeError as e:
            raise DecodeError(f"string is not UTF-8: {e.reason}") from None

    def bytes_(self) -> bytes | None:
        n = self.int32()
        if n == -1:
            return None
        if n < 0:
            raise DecodeError(f"invalid bytes length {n}")
        return bytes(self._take(n))

    def array(self, decode: Callable[[], T]) -> list[T]:
        n = self.int32()
        if n < 0:
            raise DecodeError(f"invalid array length {n}")
        # Every element occupies at least one byte, so a count larger than
        # what is left is a lie and must not drive an allocation.
        if n > self.remaining:
            raise DecodeError(
                f"array of {n} items exceeds the {self.remaining} bytes left"
            )
        return [decode() for _ in range(n)]

    def expect_end(self) -> None:
        if self.pos != self._end:
            raise DecodeError(f"{self._end - self.pos} unexpected trailing bytes")
