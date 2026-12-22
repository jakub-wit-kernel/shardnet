# SPDX-License-Identifier: Apache-2.0
"""RESP (Redis protocol) client codec for PING, GET and SET load.

Requests follow a weighted command mix (``get=9,set=1``) over a key space
of ``bench:0 .. bench:<keyspace-1>``, drawn from a seeded generator so a
run is reproducible. SET values are ``value_size`` bytes.

The reply parser understands RESP2 plus the RESP3 null, which covers
what a server sends back for these commands. It re-scans an incomplete
reply from its start on the next chunk. That is cheap for the flat
replies of this workload, and the limits on line length, bulk size,
array length and nesting keep the worst case bounded.
"""

from __future__ import annotations

import bisect
import random
from collections.abc import Mapping

from .base import Codec, ProtocolError, ReplyParser

__all__ = ["RespCodec", "RespParser", "encode_command"]

DEFAULT_MAX_BULK = 64 << 20
DEFAULT_MAX_ELEMENTS = 1 << 20
MAX_NESTING = 8
MAX_LINE = 64 * 1024
KEY_PREFIX = "bench:"

_PING = b"*1\r\n$4\r\nPING\r\n"


def encode_command(*args: bytes | str) -> bytes:
    """Encode a command as a RESP array of bulk strings."""
    parts = [b"*%d\r\n" % len(args)]
    for arg in args:
        data = arg.encode() if isinstance(arg, str) else arg
        parts.append(b"$%d\r\n%s\r\n" % (len(data), data))
    return b"".join(parts)


class RespParser(ReplyParser):
    """Counts complete RESP replies and classifies their type."""

    __slots__ = ("_buf", "_max_bulk", "_max_elements")

    def __init__(
        self, max_bulk: int = DEFAULT_MAX_BULK, max_elements: int = DEFAULT_MAX_ELEMENTS
    ) -> None:
        self._buf = bytearray()
        self._max_bulk = max_bulk
        self._max_elements = max_elements

    def feed(self, data: bytes) -> list[str]:
        buf = self._buf
        buf += data
        out: list[str] = []
        pos = 0
        while pos < len(buf):
            end, kind = self._parse(buf, pos, 0)
            if end < 0:
                break
            out.append(kind)
            pos = end
        if pos:
            del buf[:pos]
        return out

    def _line(self, buf: bytearray, pos: int) -> int:
        """Index of the CRLF ending the line at ``pos``, or -1."""
        end = buf.find(b"\r\n", pos)
        if (end if end >= 0 else len(buf)) - pos > MAX_LINE:
            raise ProtocolError("RESP line too long")
        return end

    def _int(self, raw: bytes) -> int:
        try:
            return int(raw)
        except ValueError:
            raise ProtocolError(f"bad RESP length {raw[:20]!r}") from None

    def _parse(self, buf: bytearray, pos: int, depth: int) -> tuple[int, str]:
        """(end, kind) of the reply at ``pos``; end is -1 if incomplete."""
        end = self._line(buf, pos)
        if end < 0:
            return -1, ""
        tag = buf[pos]
        if tag == 0x2B:  # '+'
            return end + 2, "ok"
        if tag == 0x2D:  # '-'
            return end + 2, "err"
        if tag == 0x3A:  # ':'
            self._int(bytes(buf[pos + 1 : end]))
            return end + 2, "int"
        if tag == 0x5F:  # '_' (RESP3 null)
            return end + 2, "nil"
        if tag == 0x24:  # '$'
            n = self._int(bytes(buf[pos + 1 : end]))
            if n == -1:
                return end + 2, "nil"
            if not 0 <= n <= self._max_bulk:
                raise ProtocolError(f"bulk length {n} out of range")
            stop = end + 2 + n
            if len(buf) < stop + 2:
                return -1, ""
            if buf[stop : stop + 2] != b"\r\n":
                raise ProtocolError("bulk string not followed by CRLF")
            return stop + 2, "bulk"
        if tag == 0x2A:  # '*'
            n = self._int(bytes(buf[pos + 1 : end]))
            if n == -1:
                return end + 2, "nil"
            if not 0 <= n <= self._max_elements:
                raise ProtocolError(f"array length {n} out of range")
            if depth >= MAX_NESTING:
                raise ProtocolError("RESP arrays nested too deeply")
            at = end + 2
            for _ in range(n):
                if at >= len(buf):
                    return -1, ""
                at, _kind = self._parse(buf, at, depth + 1)
                if at < 0:
                    return -1, ""
            return at, "array"
        raise ProtocolError(f"unknown RESP type byte {bytes([tag])!r}")


class RespCodec(Codec):
    """Weighted PING/GET/SET mix over a fixed key space."""

    def __init__(
        self,
        mix: Mapping[str, int],
        *,
        keyspace: int = 1000,
        value_size: int = 64,
        seed: int = 0,
    ) -> None:
        ops = [(op, w) for op, w in sorted(mix.items()) if w > 0]
        if not ops or any(op not in ("ping", "get", "set") for op, _ in ops):
            raise ValueError("mix needs positive weights for ping, get or set")
        if keyspace < 1:
            raise ValueError("keyspace must be >= 1")
        self._ops = [op for op, _ in ops]
        total = 0
        self._cumulative: list[int] = []
        for _, w in ops:
            total += w
            self._cumulative.append(total)
        self._total = total
        self._keyspace = keyspace
        self._value = b"v" * value_size
        self._rng = random.Random(seed)  # noqa: S311 - load pattern, not crypto

    def _next_op(self) -> str:
        if len(self._ops) == 1:
            return self._ops[0]
        pick = self._rng.randrange(self._total)
        return self._ops[bisect.bisect_right(self._cumulative, pick)]

    def request(self) -> bytes:
        op = self._next_op()
        if op == "ping":
            return _PING
        key = b"%s%d" % (KEY_PREFIX.encode(), self._rng.randrange(self._keyspace))
        if op == "get":
            return b"*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n" % (len(key), key)
        value = self._value
        return b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n" % (
            len(key),
            key,
            len(value),
            value,
        )

    def new_parser(self) -> RespParser:
        return RespParser()
