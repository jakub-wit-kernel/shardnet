# SPDX-License-Identifier: Apache-2.0
"""TCP echo, byte-compatible with ``snbench``.

A request is ``size`` bytes of ``r``; the reply is the same bytes echoed
back, so replies are delimited purely by length, exactly as in the C
client, and this codec can drive the C ``snserver``. The parser also
checks the echoed content: anything but ``r`` means the server mixed up
or corrupted a stream, which ``snbench`` would silently count as success.
"""

from __future__ import annotations

from .base import Codec, ProtocolError, ReplyParser

__all__ = ["EchoCodec", "EchoParser"]

FILL = b"r"
_OK = "ok"


class EchoParser(ReplyParser):
    __slots__ = ("_partial", "_size")

    def __init__(self, size: int) -> None:
        self._size = size
        self._partial = 0  # bytes received of the oldest reply

    def feed(self, data: bytes) -> list[str]:
        if data.strip(FILL):
            raise ProtocolError("echo reply does not match the request")
        done, self._partial = divmod(self._partial + len(data), self._size)
        return [_OK] * done


class EchoCodec(Codec):
    """Fixed-size requests echoed back verbatim."""

    def __init__(self, size: int) -> None:
        if size < 1:
            raise ValueError("size must be >= 1")
        self.size = size
        self._request = FILL * size

    def request(self) -> bytes:
        return self._request

    def burst(self, n: int) -> bytes:
        return self._request * n

    def new_parser(self) -> EchoParser:
        return EchoParser(self.size)
