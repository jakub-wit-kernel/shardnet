# SPDX-License-Identifier: Apache-2.0
"""Line protocol: one request line in, one reply line out.

This fits text services such as a ``PING``/``PONG`` health port or a
line-echo server. Replies end at ``\\n`` (a preceding ``\\r`` is ignored).
A reply that starts with ``ERR`` or ``-ERR`` is counted under the ``err``
outcome, which is the convention of most line-oriented servers.

A reply line longer than ``max_line`` raises :class:`ProtocolError`
instead of buffering without bound.
"""

from __future__ import annotations

from .base import Codec, ProtocolError, ReplyParser

__all__ = ["DEFAULT_MAX_LINE", "LineCodec", "LineParser"]

DEFAULT_MAX_LINE = 64 * 1024
_ERR_PREFIXES = (b"ERR", b"-ERR")


class LineParser(ReplyParser):
    __slots__ = ("_buf", "_max_line")

    def __init__(self, max_line: int = DEFAULT_MAX_LINE) -> None:
        self._buf = bytearray()
        self._max_line = max_line

    def feed(self, data: bytes) -> list[str]:
        buf = self._buf
        buf += data
        out: list[str] = []
        start = 0
        while True:
            end = buf.find(b"\n", start)
            if end < 0:
                break
            if end - start > self._max_line:
                raise ProtocolError(f"reply line longer than {self._max_line} bytes")
            out.append("err" if buf.startswith(_ERR_PREFIXES, start) else "ok")
            start = end + 1
        if start:
            del buf[:start]
        if len(buf) > self._max_line:
            raise ProtocolError(f"reply line longer than {self._max_line} bytes")
        return out


class LineCodec(Codec):
    """Sends ``line`` (or ``size - 1`` bytes of ``r``) plus a newline."""

    def __init__(
        self, line: str = "", size: int = 64, max_line: int = DEFAULT_MAX_LINE
    ) -> None:
        text = line.encode() if line else b"r" * max(size - 1, 0)
        if b"\n" in text or b"\r" in text:
            raise ValueError("request must be a single line")
        self._request = text + b"\n"
        self._max_line = max_line

    def request(self) -> bytes:
        return self._request

    def burst(self, n: int) -> bytes:
        return self._request * n

    def new_parser(self) -> LineParser:
        return LineParser(self._max_line)
