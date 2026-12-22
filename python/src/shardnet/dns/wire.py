# SPDX-License-Identifier: Apache-2.0
"""Bounds-checked wire readers and writers, including name compression.

:class:`Reader` decodes from an untrusted buffer. Every read checks the
bound first and raises :class:`WireError`, never ``IndexError`` or
``struct.error``. A reader can be narrowed to a sub-range (one record's
rdata) while still resolving compression pointers against the whole
message, which is what RFC 1035 pointers refer to.

Compression pointers are the classic way to make a decoder loop or read
out of bounds. Here a pointer must point strictly before the earliest
byte already used by the name being decoded. Pointer targets therefore
strictly decrease, which bounds the work by the message size without a
hop counter, and also rejects self-referencing and forward pointers.
"""

from __future__ import annotations

from .errors import WireError
from .name import MAX_NAME_LENGTH, Name

__all__ = ["Reader"]


class Reader:
    """A cursor over ``data[pos:end]`` (see the module docstring)."""

    __slots__ = ("data", "end", "pos")

    def __init__(self, data: bytes, pos: int = 0, end: int | None = None) -> None:
        self.data = data
        self.pos = pos
        self.end = len(data) if end is None else end
        if not 0 <= self.pos <= self.end <= len(data):
            raise WireError("reader bounds outside the buffer")

    def remaining(self) -> int:
        return self.end - self.pos

    def _take(self, n: int) -> int:
        start = self.pos
        if start + n > self.end:
            raise WireError(
                f"truncated: need {n} bytes at offset {start}, have {self.end - start}"
            )
        self.pos = start + n
        return start

    def u8(self) -> int:
        return self.data[self._take(1)]

    def u16(self) -> int:
        i = self._take(2)
        return (self.data[i] << 8) | self.data[i + 1]

    def u32(self) -> int:
        i = self._take(4)
        return int.from_bytes(self.data[i : i + 4], "big")

    def read(self, n: int) -> bytes:
        i = self._take(n)
        return self.data[i : i + n]

    def rest(self) -> bytes:
        return self.read(self.remaining())

    def sub(self, length: int) -> Reader:
        """A reader over the next ``length`` bytes; this one skips past them."""
        start = self._take(length)
        return Reader(self.data, start, start + length)

    def name(self) -> Name:
        """Decode a possibly compressed name starting at the cursor."""
        data = self.data
        labels: list[bytes] = []
        length = 1
        pos = self.pos
        limit = self.end
        lowest = pos
        jumped = False
        while True:
            if pos >= limit:
                raise WireError(f"truncated name at offset {pos}")
            size = data[pos]
            kind = size & 0xC0
            if kind == 0xC0:
                if pos + 1 >= limit:
                    raise WireError(f"truncated compression pointer at offset {pos}")
                target = ((size & 0x3F) << 8) | data[pos + 1]
                if not jumped:
                    self.pos = pos + 2
                    jumped = True
                    # The rdata bound no longer applies once we leave the
                    # cursor's range: pointers address the whole message.
                    limit = len(data)
                if target >= lowest:
                    raise WireError(
                        f"compression pointer at offset {pos} to {target} "
                        "does not point backwards"
                    )
                lowest = pos = target
                continue
            if kind:
                raise WireError(f"unsupported label type 0x{kind:02x} at offset {pos}")
            if size == 0:
                if not jumped:
                    self.pos = pos + 1
                return Name(labels)
            length += size + 1
            if length > MAX_NAME_LENGTH:
                raise WireError(f"name longer than {MAX_NAME_LENGTH} octets")
            if pos + 1 + size > limit:
                raise WireError(f"truncated label at offset {pos}")
            labels.append(data[pos + 1 : pos + 1 + size])
            pos += 1 + size
