# SPDX-License-Identifier: Apache-2.0
"""Incremental, sans-IO RESP parser for RESP2 and RESP3.

The parser never touches a socket. Callers :meth:`RespParser.feed` it bytes
as they arrive and call :meth:`RespParser.gets` until it returns
:data:`NEED_MORE`. Parsing is resumable at every byte boundary: partial
aggregates live on an explicit stack of frames and a partially received
bulk payload is remembered by length, so a reply split into one-byte
chunks costs the same as one received whole. Nothing is re-parsed.

A malformed stream raises :class:`~shardnet.common.errors.ProtocolError`
and poisons the parser; the connection should be closed, as Redis does.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any, Final

from shardnet.common.errors import ProtocolError

from .resp import (
    Attributed,
    BigNumber,
    Push,
    ReplyError,
    RespSet,
    SimpleString,
    VerbatimString,
)

__all__ = ["NEED_MORE", "RespParser"]


class _Sentinel:
    def __init__(self, name: str) -> None:
        self._name = name

    def __repr__(self) -> str:
        return self._name


NEED_MORE: Final[Any] = _Sentinel("NEED_MORE")
_CONTINUE: Final[Any] = _Sentinel("_CONTINUE")

_ARRAY, _MAP, _SET, _PUSH, _ATTR = b"*"[0], b"%"[0], b"~"[0], b">"[0], b"|"[0]
_BULK, _BLOB_ERROR, _VERBATIM = b"$"[0], b"!"[0], b"="[0]
# A pseudo frame kind: the value that follows a completed attribute map.
_ATTRIBUTED = -1

_INT_RE: Final = re.compile(rb"-?[0-9]+")
_DOUBLE_RE: Final = re.compile(rb"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")
_SPECIAL_DOUBLES: Final = {
    b"inf": float("inf"),
    b"+inf": float("inf"),
    b"-inf": float("-inf"),
    b"nan": float("nan"),
}
_I64_MIN: Final = -(2**63)
_I64_MAX: Final = 2**63 - 1

# Compact the buffer once this much consumed data sits in front of it.
_COMPACT_AT: Final = 64 * 1024


@dataclass(slots=True)
class _Frame:
    kind: int
    size: int
    items: list[Any] = field(default_factory=list)
    attributes: dict[Any, Any] | None = None


def _hashable(value: Any) -> Any:
    if isinstance(value, list):
        return tuple(_hashable(v) for v in value)
    if isinstance(value, dict):
        return tuple((_hashable(k), _hashable(v)) for k, v in value.items())
    return value


def _parse_int(text: bytes, what: str) -> int:
    if _INT_RE.fullmatch(text) is None:
        raise ProtocolError(f"invalid {what}: {text[:32]!r}")
    return int(text)


class RespParser:
    """Turns a byte stream into RESP values, one complete value per call.

    ``keep_attributes`` wraps values that carry a RESP3 attribute map in
    :class:`~shardnet.kv.resp.Attributed`; by default attributes are
    parsed and dropped, which is what most clients want.
    """

    def __init__(self, *, keep_attributes: bool = False) -> None:
        self._keep_attributes = keep_attributes
        self._buf = bytearray()
        self._pos = 0
        self._stack: list[_Frame] = []
        self._bulk_kind = 0
        self._bulk_len = 0
        self._error: ProtocolError | None = None

    def feed(self, data: bytes | bytearray | memoryview) -> None:
        """Append received bytes; parsing happens in :meth:`gets`."""
        self._buf += data

    @property
    def buffered(self) -> int:
        """Bytes received but not yet returned as part of a complete value."""
        return len(self._buf) - self._pos

    @property
    def idle(self) -> bool:
        """True when no value is partially parsed and nothing is buffered."""
        return not self._stack and not self._bulk_kind and self.buffered == 0

    def gets(self) -> Any:
        """The next complete value, or :data:`NEED_MORE`."""
        if self._error is not None:
            raise self._error
        try:
            return self._parse()
        except ProtocolError as e:
            self._error = e
            raise

    def __iter__(self) -> Iterator[Any]:
        """Every complete value currently buffered."""
        while (value := self.gets()) is not NEED_MORE:
            yield value

    def _compact(self) -> None:
        if self._pos == len(self._buf):
            self._buf.clear()
            self._pos = 0
        elif self._pos >= _COMPACT_AT:
            del self._buf[: self._pos]
            self._pos = 0

    def _read_line(self) -> bytes | None:
        end = self._buf.find(b"\r\n", self._pos)
        if end < 0:
            return None
        line = bytes(self._buf[self._pos : end])
        self._pos = end + 2
        return line

    def _parse(self) -> Any:
        while True:
            if self._bulk_kind:
                value = self._read_blob()
            else:
                line = self._read_line()
                if line is None:
                    return NEED_MORE
                value = self._parse_line(line)
            if value is NEED_MORE:
                return NEED_MORE
            if value is _CONTINUE:
                continue
            value = self._complete(value)
            if value is not _CONTINUE:
                self._compact()
                return value

    def _read_blob(self) -> Any:
        start = self._pos
        end = start + self._bulk_len
        if len(self._buf) < end + 2:
            return NEED_MORE
        if self._buf[end : end + 2] != b"\r\n":
            raise ProtocolError("bulk payload is not terminated by CRLF")
        payload = bytes(self._buf[start:end])
        self._pos = end + 2
        kind, self._bulk_kind = self._bulk_kind, 0
        if kind == _BLOB_ERROR:
            return ReplyError(payload.decode("utf-8", "replace"))
        if kind == _VERBATIM:
            if len(payload) < 4 or payload[3:4] != b":":
                raise ProtocolError("verbatim string lacks a format prefix")
            return VerbatimString(payload[:3].decode("ascii", "replace"), payload[4:])
        return payload

    def _parse_line(self, line: bytes) -> Any:
        if not line:
            raise ProtocolError("empty line where a type byte was expected")
        kind, rest = line[0], line[1:]
        if kind == b"+"[0]:
            return SimpleString(rest)
        if kind == b"-"[0]:
            return ReplyError(rest.decode("utf-8", "replace"))
        if kind == b":"[0]:
            n = _parse_int(rest, "integer")
            if not _I64_MIN <= n <= _I64_MAX:
                raise ProtocolError("integer out of 64-bit range")
            return n
        if kind in (_BULK, _BLOB_ERROR, _VERBATIM):
            n = _parse_int(rest, "bulk length")
            if n == -1 and kind == _BULK:
                return None
            if n < 0:
                raise ProtocolError("invalid bulk length")
            self._bulk_kind = kind
            self._bulk_len = n
            return _CONTINUE
        if kind in (_ARRAY, _MAP, _SET, _PUSH, _ATTR):
            return self._start_aggregate(kind, rest)
        if kind == b"_"[0]:
            if rest:
                raise ProtocolError("null carries no payload")
            return None
        if kind == b","[0]:
            special = _SPECIAL_DOUBLES.get(rest.lower())
            if special is not None:
                return special
            if _DOUBLE_RE.fullmatch(rest) is None:
                raise ProtocolError(f"invalid double: {rest[:32]!r}")
            return float(rest)
        if kind == b"#"[0]:
            if rest == b"t":
                return True
            if rest == b"f":
                return False
            raise ProtocolError("invalid boolean")
        if kind == b"("[0]:
            return BigNumber(_parse_int(rest, "big number"))
        raise ProtocolError(f"unknown type byte {bytes([kind])!r}")

    def _start_aggregate(self, kind: int, rest: bytes) -> Any:
        n = _parse_int(rest, "aggregate length")
        if n == -1 and kind == _ARRAY:
            return None
        if n < 0:
            raise ProtocolError("invalid multibulk length")
        size = 2 * n if kind in (_MAP, _ATTR) else n
        frame = _Frame(kind, size)
        if size == 0:
            return self._build(frame)
        self._stack.append(frame)
        return _CONTINUE

    def _complete(self, value: Any) -> Any:
        while self._stack:
            frame = self._stack[-1]
            frame.items.append(value)
            if len(frame.items) < frame.size:
                return _CONTINUE
            self._stack.pop()
            value = self._build(frame)
            if value is _CONTINUE:
                return _CONTINUE
        return value

    def _build(self, frame: _Frame) -> Any:
        items = frame.items
        if frame.kind == _ARRAY:
            return items
        if frame.kind == _SET:
            return RespSet(items)
        if frame.kind == _PUSH:
            return Push(items)
        if frame.kind == _MAP:
            return {_hashable(items[i]): items[i + 1] for i in range(0, len(items), 2)}
        if frame.kind == _ATTR:
            attrs = {_hashable(items[i]): items[i + 1] for i in range(0, len(items), 2)}
            self._stack.append(_Frame(_ATTRIBUTED, 1, attributes=attrs))
            return _CONTINUE
        assert frame.kind == _ATTRIBUTED
        if self._keep_attributes:
            return Attributed(items[0], frame.attributes or {})
        return items[0]
