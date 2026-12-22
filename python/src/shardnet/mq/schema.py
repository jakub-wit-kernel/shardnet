# SPDX-License-Identifier: Apache-2.0
"""Declarative, versioned message schemas.

A message body is a dataclass deriving from :class:`Struct` whose fields
are declared with :func:`field`, naming a wire type and the API version
that introduced the field::

    @dataclass
    class FetchPartition(Struct):
        partition: int = field(INT32)
        log_start_offset: int = field(INT64, since=1, default=-1)

    @dataclass
    class FetchTopic(Struct):
        name: str = field(STRING)
        partitions: Sequence[FetchPartition] = field(FetchPartition, array=True)

Encoding writes the fields in declaration order, skipping those newer
than the version being spoken; decoding fills skipped fields with their
defaults. That makes adding a field to a later version a one-line change
that cannot get the order wrong in one direction only.

Array fields are annotated ``Sequence[...]``: decoding produces lists,
callers may build messages from tuples.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from typing import Any, ClassVar, Self

from .wire import DecodeError, Reader, Writer

__all__ = [
    "BOOL",
    "BYTES",
    "INT8",
    "INT16",
    "INT32",
    "INT64",
    "NBYTES",
    "NSTRING",
    "STRING",
    "Array",
    "Struct",
    "WireType",
    "field",
]


class WireType:
    """How one field is written and read."""

    def write(self, w: Writer, value: Any, version: int) -> None:
        raise NotImplementedError

    def read(self, r: Reader, version: int) -> Any:
        raise NotImplementedError


class _Primitive(WireType):
    def __init__(
        self,
        name: str,
        write: Callable[[Writer, Any], None],
        read: Callable[[Reader], Any],
        nullable: bool = True,
    ) -> None:
        self.name = name
        self._write = write
        self._read = read
        self._nullable = nullable

    def write(self, w: Writer, value: Any, version: int) -> None:
        self._write(w, value)

    def read(self, r: Reader, version: int) -> Any:
        value = self._read(r)
        if value is None and not self._nullable:
            raise DecodeError(f"null where a non-null {self.name} is required")
        return value

    def __repr__(self) -> str:
        return self.name


INT8 = _Primitive("int8", Writer.int8, Reader.int8)
INT16 = _Primitive("int16", Writer.int16, Reader.int16)
INT32 = _Primitive("int32", Writer.int32, Reader.int32)
INT64 = _Primitive("int64", Writer.int64, Reader.int64)
BOOL = _Primitive("bool", Writer.boolean, Reader.boolean)
STRING = _Primitive("string", Writer.string, Reader.string, nullable=False)
NSTRING = _Primitive("nullable string", Writer.string, Reader.string)
BYTES = _Primitive("bytes", Writer.bytes_, Reader.bytes_, nullable=False)
NBYTES = _Primitive("nullable bytes", Writer.bytes_, Reader.bytes_)


class _StructType(WireType):
    def __init__(self, cls: type[Struct]) -> None:
        self.cls = cls

    def write(self, w: Writer, value: Any, version: int) -> None:
        value.encode(w, version)

    def read(self, r: Reader, version: int) -> Any:
        return self.cls.decode(r, version)


class Array(WireType):
    """An ``int32``-counted sequence; ``nullable`` allows ``-1`` for null."""

    def __init__(self, item: WireType, *, nullable: bool = False) -> None:
        self.item = item
        self.nullable = nullable

    def write(self, w: Writer, value: Any, version: int) -> None:
        if value is None:
            if not self.nullable:
                raise ValueError("null array where a non-null one is required")
            w.int32(-1)
            return
        w.int32(len(value))
        for item in value:
            self.item.write(w, item, version)

    def read(self, r: Reader, version: int) -> Any:
        if self.nullable:
            # Peek so the shared bounded array reader still does the work.
            saved = r.pos
            if r.int32() == -1:
                return None
            r.pos = saved
        return r.array(lambda: self.item.read(r, version))


def field(
    kind: WireType | type[Struct],
    *,
    array: bool = False,
    nullable: bool = False,
    since: int = 0,
    default: Any = dataclasses.MISSING,
) -> Any:
    """Declare a wire field of type ``kind`` (a wire type or a struct).

    ``array`` makes it an ``int32``-counted sequence, ``nullable`` lets
    that sequence be null. Fields added after version 0 need a default.
    """
    if since > 0 and default is dataclasses.MISSING:
        raise TypeError("a field added in a later version needs a default")
    wire = kind if isinstance(kind, WireType) else _StructType(kind)
    if array:
        wire = Array(wire, nullable=nullable)
    meta = {"wire": wire, "since": since}
    if isinstance(default, list):
        return dataclasses.field(default_factory=lambda: list(default), metadata=meta)
    return dataclasses.field(default=default, metadata=meta)


class Struct:
    """Base for dataclasses encoded with :func:`field` declarations."""

    _wire_fields: ClassVar[dict[type, tuple[tuple[str, WireType, int], ...]]] = {}

    @classmethod
    def wire_fields(cls) -> tuple[tuple[str, WireType, int], ...]:
        fields = Struct._wire_fields.get(cls)
        if fields is None:
            fields = tuple(
                (f.name, f.metadata["wire"], f.metadata["since"])
                for f in dataclasses.fields(cls)  # type: ignore[arg-type]
                if "wire" in f.metadata
            )
            Struct._wire_fields[cls] = fields
        return fields

    def encode(self, w: Writer, version: int) -> None:
        for name, kind, since in self.wire_fields():
            if version >= since:
                kind.write(w, getattr(self, name), version)

    @classmethod
    def decode(cls, r: Reader, version: int) -> Self:
        kwargs = {
            name: kind.read(r, version)
            for name, kind, since in cls.wire_fields()
            if version >= since
        }
        return cls(**kwargs)

    def to_bytes(self, version: int = 0) -> bytes:
        w = Writer()
        self.encode(w, version)
        return w.getvalue()

    @classmethod
    def from_bytes(cls, data: bytes | memoryview, version: int = 0) -> Self:
        """Decode a whole buffer; trailing bytes are an error."""
        r = Reader(data)
        value = cls.decode(r, version)
        r.expect_end()
        return value
