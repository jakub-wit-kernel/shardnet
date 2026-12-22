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

__all__ = [
    "DEFAULT_MAX_BULK_LEN",
    "DEFAULT_MAX_DEPTH",
    "DEFAULT_MAX_INLINE_LEN",
    "DEFAULT_MAX_MULTIBULK_LEN",
    "NEED_MORE",
    "RespParser",
    "split_args",
]

DEFAULT_MAX_BULK_LEN: Final = 512 * 1024 * 1024
DEFAULT_MAX_MULTIBULK_LEN: Final = 4 * 1024 * 1024
DEFAULT_MAX_DEPTH: Final = 32
DEFAULT_MAX_INLINE_LEN: Final = 64 * 1024
DEFAULT_MAX_LINE_LEN: Final = 1024 * 1024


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
_DOUBLE_RE: Final = re.compile(
    rb"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?"
)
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

    ``requests=True`` switches to the server side of the protocol: every
    value is a command, either an array of bulk strings or an inline
    command line (``SET k v``, as typed into telnet), and each command is
    returned as ``list[bytes]``. Empty commands are skipped.

    Everything a peer controls is bounded: bulk payload length, the
    element count of one aggregate, nesting depth, and the length of a
    header or inline line. The limits are public attributes so a server
    can tighten them for connections that have not authenticated yet.
    """

    def __init__(
        self,
        *,
        requests: bool = False,
        keep_attributes: bool = False,
        max_bulk_len: int = DEFAULT_MAX_BULK_LEN,
        max_multibulk_len: int = DEFAULT_MAX_MULTIBULK_LEN,
        max_depth: int = DEFAULT_MAX_DEPTH,
        max_line_len: int | None = None,
    ) -> None:
        self._requests = requests
        self._keep_attributes = keep_attributes
        self.max_bulk_len = max_bulk_len
        self.max_multibulk_len = max_multibulk_len
        self.max_depth = max_depth
        if max_line_len is None:
            max_line_len = DEFAULT_MAX_INLINE_LEN if requests else DEFAULT_MAX_LINE_LEN
        self.max_line_len = max_line_len
        # Where the next search for a line terminator starts, so a long
        # line arriving in small pieces is scanned once, not once per piece.
        self._scan_from = 0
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

    def _find_terminator(self, terminator: bytes, what: str) -> int:
        start = max(self._pos, self._scan_from)
        end = self._buf.find(terminator, start)
        if end < 0:
            if len(self._buf) - self._pos > self.max_line_len:
                raise ProtocolError(f"too big {what}")
            # The terminator may straddle the next chunk.
            self._scan_from = max(self._pos, len(self._buf) - len(terminator) + 1)
            return -1
        self._scan_from = 0
        if end - self._pos > self.max_line_len:
            raise ProtocolError(f"too big {what}")
        return end

    def _read_line(self) -> bytes | None:
        end = self._find_terminator(b"\r\n", "line")
        if end < 0:
            return None
        line = bytes(self._buf[self._pos : end])
        self._pos = end + 2
        return line

    def _parse(self) -> Any:
        while True:
            if self._bulk_kind:
                value = self._read_blob()
            elif self._requests and not self._stack:
                if self.buffered == 0:
                    return NEED_MORE
                if self._buf[self._pos] != _ARRAY:
                    value = self._read_inline()
                    if value is NEED_MORE or value:
                        self._compact()
                        return value
                    continue
                line = self._read_line()
                if line is None:
                    return NEED_MORE
                value = self._start_request(line)
            else:
                line = self._read_line()
                if line is None:
                    return NEED_MORE
                value = (
                    self._parse_request_arg(line)
                    if self._requests
                    else (self._parse_line(line))
                )
            if value is NEED_MORE:
                return NEED_MORE
            if value is _CONTINUE:
                continue
            value = self._complete(value)
            if value is not _CONTINUE:
                self._compact()
                return value

    def _read_inline(self) -> Any:
        end = self._find_terminator(b"\n", "inline request")
        if end < 0:
            return NEED_MORE
        line = bytes(self._buf[self._pos : end]).rstrip(b"\r")
        self._pos = end + 1
        try:
            return split_args(line)
        except ValueError:
            raise ProtocolError("unbalanced quotes in request") from None

    def _start_request(self, line: bytes) -> Any:
        n = _parse_int(line[1:], "multibulk length")
        if n <= 0:
            # Redis treats "*0" and "*-1" as empty commands and moves on.
            return _CONTINUE
        if n > self.max_multibulk_len:
            raise ProtocolError("invalid multibulk length")
        self._stack.append(_Frame(_ARRAY, n))
        return _CONTINUE

    def _parse_request_arg(self, line: bytes) -> Any:
        if not line or line[0] != _BULK:
            got = line[:1].decode("latin-1") or "\\r\\n"
            raise ProtocolError(f"expected '$', got '{got}'")
        n = _parse_int(line[1:], "bulk length")
        if n < 0 or n > self.max_bulk_len:
            raise ProtocolError("invalid bulk length")
        self._bulk_kind = _BULK
        self._bulk_len = n
        return _CONTINUE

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
            if n < 0 or n > self.max_bulk_len:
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
        size = 2 * n if kind in (_MAP, _ATTR) else n
        if n < 0 or size > self.max_multibulk_len:
            raise ProtocolError("invalid multibulk length")
        frame = _Frame(kind, size)
        if size == 0:
            return self._build(frame)
        if len(self._stack) >= self.max_depth:
            raise ProtocolError("nesting too deep")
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
            if len(self._stack) >= self.max_depth:
                raise ProtocolError("nesting too deep")
            self._stack.append(_Frame(_ATTRIBUTED, 1, attributes=attrs))
            return _CONTINUE
        # The only kind left is _ATTRIBUTED: the value after an attribute map.
        if self._keep_attributes:
            return Attributed(items[0], frame.attributes or {})
        return items[0]


_ESCAPES: Final = {
    ord("n"): b"\n",
    ord("r"): b"\r",
    ord("t"): b"\t",
    ord("b"): b"\b",
    ord("a"): b"\a",
}
_HEX: Final = frozenset(b"0123456789abcdefABCDEF")
_SPACE: Final = frozenset(b" \t\r\n\v\f")


def split_args(line: bytes) -> list[bytes]:
    """Split a command line into arguments using redis-cli quoting rules.

    Double quotes support ``\\n``, ``\\r``, ``\\t``, ``\\b``, ``\\a``
    and ``\\xHH`` escapes; single quotes only ``\\'``. A closing quote must
    be followed by whitespace or the end of the line. Raises ValueError for
    unbalanced quotes.
    """
    args: list[bytes] = []
    i, n = 0, len(line)
    while True:
        while i < n and line[i] in _SPACE:
            i += 1
        if i >= n:
            return args
        current = bytearray()
        quote = 0
        while True:
            if i >= n:
                if quote:
                    raise ValueError("unbalanced quotes")
                break
            c = line[i]
            if quote == 0x22:  # inside "..."
                if (
                    c == 0x5C
                    and i + 3 < n
                    and line[i + 1] == ord("x")
                    and (line[i + 2] in _HEX and line[i + 3] in _HEX)
                ):
                    current.append(int(line[i + 2 : i + 4], 16))
                    i += 3
                elif c == 0x5C and i + 1 < n:
                    i += 1
                    current += _ESCAPES.get(line[i], bytes([line[i]]))
                elif c == 0x22:
                    if i + 1 < n and line[i + 1] not in _SPACE:
                        raise ValueError("closing quote must be followed by a space")
                    quote = 0
                    i += 1
                    break
                else:
                    current.append(c)
            elif quote == 0x27:  # inside '...'
                if c == 0x5C and i + 1 < n and line[i + 1] == 0x27:
                    i += 1
                    current.append(0x27)
                elif c == 0x27:
                    if i + 1 < n and line[i + 1] not in _SPACE:
                        raise ValueError("closing quote must be followed by a space")
                    quote = 0
                    i += 1
                    break
                else:
                    current.append(c)
            elif c in _SPACE:
                break
            elif c in (0x22, 0x27):
                quote = c
            else:
                current.append(c)
            i += 1
        args.append(bytes(current))
