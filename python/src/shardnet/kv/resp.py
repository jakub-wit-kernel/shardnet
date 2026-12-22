# SPDX-License-Identifier: Apache-2.0
"""RESP value types and the encoder for RESP2 and RESP3.

Replies are ordinary Python values wherever the mapping is unambiguous:
``bytes`` is a bulk string, ``int`` an integer, ``None`` a null, ``list``
an array, ``dict`` a map, ``set`` a set, ``float`` a double and ``bool`` a
boolean. The few RESP types without a natural Python counterpart get small
wrapper classes (:class:`SimpleString`, :class:`VerbatimString`,
:class:`BigNumber`, :class:`Push`, :class:`RespSet`, :class:`Attributed`)
and errors are :class:`ReplyError` instances, so a pipeline can hold
replies and errors side by side.

The encoder takes the negotiated protocol version and degrades RESP3-only
types the way Redis does for RESP2 clients: maps become flat arrays,
doubles and big numbers become bulk strings, booleans become integers and
pushes become plain arrays.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Final

from shardnet.common.errors import ShardnetError

__all__ = [
    "CRLF",
    "NULL_ARRAY",
    "OK",
    "Attributed",
    "BigNumber",
    "Push",
    "ReplyError",
    "RespSet",
    "SimpleString",
    "VerbatimString",
    "encode",
    "encode_command",
    "format_double",
]

CRLF: Final = b"\r\n"

_I64_MIN: Final = -(2**63)
_I64_MAX: Final = 2**63 - 1


class SimpleString(bytes):
    """A RESP simple string such as ``+OK``; it may not contain CR or LF."""

    __slots__ = ()

    def __repr__(self) -> str:
        return f"SimpleString({bytes(self)!r})"


OK: Final = SimpleString(b"OK")


class BigNumber(int):
    """An integer sent as a RESP3 big number (``(`` type) even if it is small."""

    __slots__ = ()


class Push(list[Any]):
    """A RESP3 out-of-band push message (pub/sub deliveries, for example)."""

    __slots__ = ()


class RespSet(list[Any]):
    """A RESP3 set that keeps wire order and may hold unhashable members."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class VerbatimString:
    """RESP3 verbatim string: ``fmt`` is a three-letter hint such as ``txt``."""

    fmt: str
    data: bytes

    def __post_init__(self) -> None:
        if len(self.fmt) != 3:
            raise ValueError("verbatim format must be exactly three characters")


@dataclass(frozen=True, slots=True)
class Attributed:
    """A reply preceded by a RESP3 attribute map (out-of-band metadata)."""

    value: Any
    attributes: dict[Any, Any] = field(default_factory=dict)


class ReplyError(ShardnetError):
    """An error reply (``-ERR ...``), raised by commands and by clients.

    The first word of the message is the error code (``ERR``,
    ``WRONGTYPE``, ``EXECABORT`` ...), as in Redis.
    """

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message

    @property
    def code(self) -> str:
        return self.message.split(" ", 1)[0]

    def __eq__(self, other: object) -> bool:
        return isinstance(other, ReplyError) and other.message == self.message

    def __hash__(self) -> int:
        return hash(self.message)


class _NullArray:
    """The RESP2 null array (``*-1``); RESP3 has a single null type."""

    _instance: _NullArray | None = None

    def __new__(cls) -> _NullArray:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:
        return "NULL_ARRAY"

    def __bool__(self) -> bool:
        return False


NULL_ARRAY: Final = _NullArray()


def format_double(value: float) -> bytes:
    """Shortest round-trip text for ``value``, spelled the way Redis does.

    Integral values print without a fraction (``3`` not ``3.0``) and
    infinities as ``inf`` / ``-inf``.
    """
    if math.isinf(value):
        return b"inf" if value > 0 else b"-inf"
    if math.isnan(value):
        return b"nan"
    if value.is_integer() and abs(value) < 1e17:
        return str(int(value)).encode()
    return repr(value).encode()


def _header(prefix: bytes, n: int) -> bytes:
    return b"%b%d\r\n" % (prefix, n)


def _line(prefix: bytes, text: bytes) -> bytes:
    if b"\r" in text or b"\n" in text:
        raise ValueError(f"{prefix!r} line must not contain CR or LF")
    return prefix + text + CRLF


def _bulk(data: bytes) -> bytes:
    return b"$%d\r\n%b\r\n" % (len(data), data)


def _encode_error(err: ReplyError, proto: int) -> bytes:
    msg = err.message.encode("utf-8", "replace")
    if b"\r" in msg or b"\n" in msg:
        if proto >= 3:
            return b"!%d\r\n%b\r\n" % (len(msg), msg)
        msg = msg.replace(b"\r", b" ").replace(b"\n", b" ")
    return b"-" + msg + CRLF


def _encode_aggregate(
    out: list[bytes], prefix: bytes, items: Iterable[Any], n: int, proto: int
) -> None:
    out.append(_header(prefix, n))
    for item in items:
        _encode_into(out, item, proto)


def _encode_into(out: list[bytes], value: Any, proto: int) -> None:
    # Order matters: bool before int, the bytes/list subclasses before
    # their bases.
    if value is None:
        out.append(b"_\r\n" if proto >= 3 else b"$-1\r\n")
    elif value is NULL_ARRAY:
        out.append(b"_\r\n" if proto >= 3 else b"*-1\r\n")
    elif isinstance(value, SimpleString):
        out.append(_line(b"+", value))
    elif isinstance(value, bytes | bytearray | memoryview):
        out.append(_bulk(bytes(value)))
    elif isinstance(value, str):
        out.append(_bulk(value.encode()))
    elif isinstance(value, bool):
        if proto >= 3:
            out.append(b"#t\r\n" if value else b"#f\r\n")
        else:
            out.append(b":1\r\n" if value else b":0\r\n")
    elif isinstance(value, int):
        if isinstance(value, BigNumber) or not _I64_MIN <= value <= _I64_MAX:
            text = str(int(value)).encode()
            out.append(b"(" + text + CRLF if proto >= 3 else _bulk(text))
        else:
            out.append(b":%d\r\n" % value)
    elif isinstance(value, float):
        text = format_double(value)
        out.append(b"," + text + CRLF if proto >= 3 else _bulk(text))
    elif isinstance(value, ReplyError):
        out.append(_encode_error(value, proto))
    elif isinstance(value, Push):
        _encode_aggregate(out, b">" if proto >= 3 else b"*", value, len(value), proto)
    elif isinstance(value, RespSet | set | frozenset):
        _encode_aggregate(out, b"~" if proto >= 3 else b"*", value, len(value), proto)
    elif isinstance(value, list | tuple):
        _encode_aggregate(out, b"*", value, len(value), proto)
    elif isinstance(value, dict):
        flat = (x for kv in value.items() for x in kv)
        if proto >= 3:
            _encode_aggregate(out, b"%", flat, len(value), proto)
        else:
            _encode_aggregate(out, b"*", flat, 2 * len(value), proto)
    elif isinstance(value, VerbatimString):
        if proto >= 3:
            payload = value.fmt.encode() + b":" + value.data
            out.append(b"=%d\r\n%b\r\n" % (len(payload), payload))
        else:
            out.append(_bulk(value.data))
    elif isinstance(value, Attributed):
        if proto >= 3:
            attrs = value.attributes
            flat = (x for kv in attrs.items() for x in kv)
            _encode_aggregate(out, b"|", flat, len(attrs), proto)
        _encode_into(out, value.value, proto)
    else:
        raise TypeError(f"cannot encode {type(value).__name__} as RESP")


def encode(value: Any, proto: int = 2) -> bytes:
    """Serialize ``value`` for a peer speaking RESP ``proto`` (2 or 3)."""
    out: list[bytes] = []
    _encode_into(out, value, proto)
    return b"".join(out)


def _arg_bytes(arg: Any) -> bytes:
    if isinstance(arg, bytes):
        return arg
    if isinstance(arg, str):
        return arg.encode()
    if isinstance(arg, bytearray | memoryview):
        return bytes(arg)
    if isinstance(arg, bool):
        raise TypeError("booleans are ambiguous as command arguments")
    if isinstance(arg, int):
        return str(arg).encode()
    if isinstance(arg, float):
        return format_double(arg)
    raise TypeError(f"cannot send {type(arg).__name__} as a command argument")


def encode_command(*args: Any) -> bytes:
    """A request: an array of bulk strings, converting str, int and float."""
    parts = [_header(b"*", len(args))]
    parts.extend(_bulk(_arg_bytes(a)) for a in args)
    return b"".join(parts)
