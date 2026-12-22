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

_HEAD, _BODY, _CHUNK_SIZE, _CHUNK_DATA, _CHUNK_END, _TRAILER = range(6)
_MAX_CHUNK_LINE = 1024
_HEX_DIGITS = b"0123456789abcdefABCDEF"


class HttpParser(ReplyParser):
    """Finds response boundaries in a stream of HTTP/1.x responses."""

    __slots__ = (
        "_buf",
        "_close_after",
        "_max_header",
        "_remaining",
        "_state",
        "_status",
        "_trailer_bytes",
    )

    def __init__(self, max_header: int = DEFAULT_MAX_HEADER) -> None:
        self._buf = bytearray()
        self._max_header = max_header
        self._state = _HEAD
        self._remaining = 0
        self._status = ""
        self._close_after = False
        self._trailer_bytes = 0

    @property
    def close_after(self) -> bool:
        return self._close_after

    def feed(self, data: bytes) -> list[str]:
        buf = self._buf
        buf += data
        out: list[str] = []
        pos = 0
        while True:
            state = self._state
            if state == _HEAD:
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
            elif state in (_BODY, _CHUNK_DATA):
                take = min(self._remaining, len(buf) - pos)
                pos += take
                self._remaining -= take
                if self._remaining:
                    break
                if state == _BODY:
                    self._state = _HEAD
                    out.append(self._status)
                else:
                    self._state = _CHUNK_END
            elif state == _CHUNK_END:
                if len(buf) - pos < 2:
                    break
                if buf[pos : pos + 2] != b"\r\n":
                    raise ProtocolError("chunk data not followed by CRLF")
                pos += 2
                self._state = _CHUNK_SIZE
            else:
                end = buf.find(b"\r\n", pos)
                limit = _MAX_CHUNK_LINE if state == _CHUNK_SIZE else self._max_header
                if (end if end >= 0 else len(buf)) - pos > limit:
                    raise ProtocolError("chunk size or trailer line too long")
                if end < 0:
                    break
                line = bytes(buf[pos:end])
                pos = end + 2
                if state == _CHUNK_SIZE:
                    self._start_chunk(line)
                elif line:
                    self._trailer_bytes += len(line) + 2
                    if self._trailer_bytes > self._max_header:
                        raise ProtocolError("trailers too large")
                else:
                    self._state = _HEAD
                    out.append(self._status)
        if pos:
            del buf[:pos]
        return out

    def _start_chunk(self, line: bytes) -> None:
        text = line.partition(b";")[0].strip()
        if not text or len(text) > 15 or text.strip(_HEX_DIGITS):
            raise ProtocolError(f"bad chunk size {line[:40]!r}")
        size = int(text, 16)
        if size == 0:
            self._state = _TRAILER
            self._trailer_bytes = 0
        else:
            self._state = _CHUNK_DATA
            self._remaining = size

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
        chunked = False
        for line in lines[1:]:
            name, sep, value = line.partition(b":")
            if not sep:
                raise ProtocolError(f"bad header line {line[:80]!r}")
            key = name.strip().lower()
            if key == b"content-length":
                length = self._content_length(value.strip(), length)
            elif key == b"transfer-encoding":
                codings = [c.strip() for c in value.lower().split(b",")]
                chunked = codings[-1] == b"chunked"
                if not chunked:
                    raise ProtocolError("unsupported transfer coding")
        if chunked:
            # RFC 9112 6.3: chunked framing wins over Content-Length.
            self._state = _CHUNK_SIZE
        elif length:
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
