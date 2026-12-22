# SPDX-License-Identifier: Apache-2.0
"""HTTP/1.1 keep-alive client codec.

The request is built once (method, path, ``Host``, extra headers and, for
POST and PUT, a body of ``body_size`` bytes) and resent verbatim, so
generating load costs one buffer write per request. Pipelining needs no
special support: responses come back in request order on a keep-alive
connection, and the parser simply walks them one after another.

The parser tracks just enough to find where each response ends: the
status line and the ``Content-Length``, ``Transfer-Encoding`` and
``Connection`` headers. Bodies are skipped, not stored. The status code
is the outcome, so reports can show a status code table.
"""

from __future__ import annotations

from .base import Codec, ProtocolError, ReplyParser

__all__ = ["DEFAULT_MAX_HEADER", "HttpCodec", "HttpParser"]

DEFAULT_MAX_HEADER = 64 * 1024

_HEAD, _BODY = range(2)


class HttpParser(ReplyParser):
    """Finds response boundaries in a stream of HTTP/1.x responses."""

    __slots__ = (
        "_buf",
        "_close_after",
        "_max_header",
        "_remaining",
        "_state",
        "_status",
    )

    def __init__(self, max_header: int = DEFAULT_MAX_HEADER) -> None:
        self._buf = bytearray()
        self._max_header = max_header
        self._state = _HEAD
        self._remaining = 0
        self._status = ""
        self._close_after = False

    @property
    def close_after(self) -> bool:
        return self._close_after

    def feed(self, data: bytes) -> list[str]:
        buf = self._buf
        buf += data
        out: list[str] = []
        pos = 0
        while True:
            if self._state == _HEAD:
                end = buf.find(b"\r\n\r\n", pos)
                if end < 0:
                    if len(buf) - pos > self._max_header:
                        raise ProtocolError("response header too large")
                    break
                if end - pos > self._max_header:
                    raise ProtocolError("response header too large")
                self._parse_head(bytes(buf[pos:end]))
                pos = end + 4
                if self._state == _HEAD:
                    out.append(self._status)
            else:
                take = min(self._remaining, len(buf) - pos)
                pos += take
                self._remaining -= take
                if self._remaining:
                    break
                self._state = _HEAD
                out.append(self._status)
        if pos:
            del buf[:pos]
        return out

    def _parse_head(self, head: bytes) -> None:
        lines = head.split(b"\r\n")
        status_line = lines[0]
        version, _, rest = status_line.partition(b" ")
        code = rest[:3]
        if (
            not version.startswith(b"HTTP/1.")
            or len(code) != 3
            or not code.isdigit()
            or rest[3:4] not in (b"", b" ")
        ):
            raise ProtocolError(f"bad status line {status_line[:80]!r}")
        self._status = code.decode()
        length: int | None = None
        for line in lines[1:]:
            name, sep, value = line.partition(b":")
            if not sep:
                raise ProtocolError(f"bad header line {line[:80]!r}")
            if name.strip().lower() == b"content-length":
                length = self._content_length(value.strip(), length)
        if length:
            self._state = _BODY
            self._remaining = length

    @staticmethod
    def _content_length(value: bytes, previous: int | None) -> int:
        if not value.isdigit() or len(value) > 18:
            raise ProtocolError(f"bad Content-Length {value[:40]!r}")
        length = int(value)
        if previous is not None and previous != length:
            raise ProtocolError("conflicting Content-Length headers")
        return length


class HttpCodec(Codec):
    """Builds one keep-alive request and resends it."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        method: str = "GET",
        path: str = "/",
        headers: tuple[str, ...] = (),
        body_size: int = 0,
        max_header: int = DEFAULT_MAX_HEADER,
    ) -> None:
        self.method = method.upper()
        names = {h.partition(":")[0].strip().lower() for h in headers}
        if names & {"content-length", "transfer-encoding"}:
            raise ValueError("the body length headers are set by the benchmark")
        lines = [f"{self.method} {path} HTTP/1.1"]
        if "host" not in names:
            host_text = f"[{host}]" if ":" in host else host
            lines.append(f"Host: {host_text}:{port}")
        if "user-agent" not in names:
            lines.append("User-Agent: shardnet-bench")
        lines.extend(h.strip() for h in headers)
        body = b""
        if self.method in ("POST", "PUT"):
            body = b"r" * body_size
            lines.append(f"Content-Length: {body_size}")
        self._request = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + body
        self._max_header = max_header

    def request(self) -> bytes:
        return self._request

    def burst(self, n: int) -> bytes:
        return self._request * n

    def new_parser(self) -> HttpParser:
        return HttpParser(self._max_header)
