# SPDX-License-Identifier: Apache-2.0
"""Incremental, sans-IO HTTP/1.1 message parser.

The parser owns no socket and no event loop. Bytes go in with
:meth:`RequestParser.feed`; :meth:`~RequestParser.next_event` hands back
one event at a time (a head, a piece of body, the end of the message)
or a :class:`Pending` marker saying more bytes are needed. Because it is
pure, every framing rule is tested by feeding byte strings, and the same
code serves the asyncio server and the client.

Bytes are consumed as soon as they are understood. Lines are located
incrementally with a scan offset, so feeding one byte at a time costs
linear time rather than quadratic. Every quantity a peer controls is
checked against :class:`Limits` before it is buffered.

Validation is strict on purpose (RFC 9112): CRLF line endings only, no
whitespace before the colon of a field, no obsolete line folding, no
control characters in names or values.
"""

from __future__ import annotations

import enum
import re
from dataclasses import dataclass, field

from .errors import (
    BodyTooLargeError,
    HeadersTooLargeError,
    ParseError,
    UnsupportedError,
    UriTooLongError,
    VersionNotSupportedError,
)
from .headers import Headers

__all__ = [
    "ConnectionClosed",
    "Data",
    "EndOfMessage",
    "Event",
    "Limits",
    "Pending",
    "RequestHead",
    "RequestParser",
]

_TOKEN = re.compile(rb"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_FIELD_VALUE = re.compile(rb"[\t\x20-\x7e\x80-\xff]*")
_TARGET = re.compile(rb"[\x21-\x7e]+")
_VERSION = re.compile(rb"HTTP/([0-9])\.([0-9])")
_CHUNK_SIZE = re.compile(rb"[0-9A-Fa-f]{1,16}")
_ABSOLUTE = re.compile(rb"[A-Za-z][A-Za-z0-9+.\-]*://.*")
_AUTHORITY = re.compile(rb"[^/?#@]+:[0-9]{1,5}")


@dataclass(frozen=True, slots=True)
class Limits:
    """Bounds on everything a peer controls while sending a message.

    ``max_body`` of None means unlimited, for callers that stream bodies
    straight to disk or another socket.
    """

    max_line: int = 8 * 1024
    max_header_line: int = 8 * 1024
    max_header_bytes: int = 64 * 1024
    max_headers: int = 100
    max_body: int | None = 1024 * 1024
    max_chunk_line: int = 1024


@dataclass(slots=True)
class RequestHead:
    """The request line and header fields of one request."""

    method: str
    target: str
    version: tuple[int, int]
    headers: Headers
    keep_alive: bool = True
    content_length: int | None = None
    chunked: bool = False
    expect_continue: bool = False
    """The client waits for ``100 Continue`` before sending the body."""
    upgrade: str | None = None
    """Lower-cased ``Upgrade`` protocol when ``Connection: upgrade`` is set."""


@dataclass(slots=True)
class Data:
    """A piece of message body, in arrival order."""

    data: bytes


@dataclass(slots=True)
class EndOfMessage:
    """The message is complete."""

    trailers: Headers = field(default_factory=Headers)


@dataclass(slots=True)
class ConnectionClosed:
    """The peer closed its side cleanly, between two messages."""


Event = RequestHead | Data | EndOfMessage | ConnectionClosed


class Pending(enum.Enum):
    """Returned by ``next_event`` when there is no event to hand out."""

    NEED_DATA = "need-data"
    """Feed more bytes."""
    PAUSED = "paused"
    """A message ended; call ``start_next()`` before parsing another."""


class _State(enum.Enum):
    START = enum.auto()
    HEADERS = enum.auto()
    BODY = enum.auto()
    CHUNK_SIZE = enum.auto()
    CHUNK_DATA = enum.auto()
    CHUNK_END = enum.auto()
    TRAILERS = enum.auto()
    DONE = enum.auto()


class RequestParser:
    """Turns the bytes of a client's stream into request events."""

    def __init__(self, limits: Limits | None = None) -> None:
        self.limits = limits or Limits()
        self._buf = bytearray()
        self._scan = 0
        self._eof = False
        self.keep_alive = True
        self._state = _State.START
        self._method = ""
        self._target = ""
        self._version = (1, 1)
        self._headers = Headers()
        self._trailers = Headers()
        self._head_bytes = 0
        self._body_bytes = 0
        self._remaining = 0

    def feed(self, data: bytes) -> None:
        """Append bytes received from the peer."""
        if self._eof:
            raise RuntimeError("feed() after feed_eof()")
        self._buf += data

    def feed_eof(self) -> None:
        """Record that the peer will send nothing more."""
        self._eof = True

    @property
    def buffered(self) -> int:
        """Bytes received but not yet turned into events.

        Servers pause reading when this grows, so a client that pipelines
        requests faster than they are answered cannot fill memory.
        """
        return len(self._buf)

    def take_buffered(self) -> bytes:
        """Remove and return unparsed bytes, after a protocol switch."""
        if self._state is not _State.DONE:
            raise RuntimeError("the current message is not complete")
        data = bytes(self._buf)
        self._buf.clear()
        self._scan = 0
        return data

    def next_event(self) -> Event | Pending:
        """The next event, or a :class:`Pending` marker. Raises ParseError."""
        event = self._next_event()
        if event is Pending.NEED_DATA and self._eof:
            if self._state is _State.START and not self._buf:
                self._state = _State.DONE
                self.keep_alive = False
                return ConnectionClosed()
            raise ParseError("connection closed in the middle of a request")
        return event

    def _next_event(self) -> Event | Pending:
        while True:
            state = self._state
            if state is _State.START:
                line = self._line(self.limits.max_line, UriTooLongError)
                if line is None:
                    return Pending.NEED_DATA
                # RFC 9112 2.2: ignore empty lines before the request line.
                if line:
                    self._start_line(line)
            elif state is _State.HEADERS:
                line = self._line(self.limits.max_header_line, HeadersTooLargeError)
                if line is None:
                    return Pending.NEED_DATA
                if line:
                    self._header_line(line, self._headers)
                    continue
                return self._finish_head()
            elif state is _State.CHUNK_SIZE:
                line = self._line(self.limits.max_chunk_line, ParseError)
                if line is None:
                    return Pending.NEED_DATA
                self._chunk_size_line(line)
            elif state is _State.CHUNK_DATA:
                if not self._buf:
                    return Pending.NEED_DATA
                data = self._take(self._remaining)
                if self._remaining == 0:
                    self._state = _State.CHUNK_END
                return Data(data)
            elif state is _State.CHUNK_END:
                if len(self._buf) < 2:
                    return Pending.NEED_DATA
                if self._buf[:2] != b"\r\n":
                    raise ParseError("chunk data not followed by CRLF")
                del self._buf[:2]
                self._state = _State.CHUNK_SIZE
            elif state is _State.TRAILERS:
                line = self._line(self.limits.max_header_line, HeadersTooLargeError)
                if line is None:
                    return Pending.NEED_DATA
                if line:
                    self._header_line(line, self._trailers)
                    continue
                self._state = _State.DONE
                return EndOfMessage(self._trailers)
            elif state is _State.BODY:
                if self._remaining == 0:
                    self._state = _State.DONE
                    return EndOfMessage()
                if not self._buf:
                    return Pending.NEED_DATA
                return Data(self._take(self._remaining))
            else:
                return Pending.PAUSED

    def start_next(self) -> None:
        """Begin parsing the next message on the same connection."""
        if self._state is not _State.DONE:
            raise RuntimeError("the current message is not complete")
        if not self.keep_alive:
            raise RuntimeError("the connection is not persistent")
        self._state = _State.START
        self._headers = Headers()
        self._trailers = Headers()
        self._head_bytes = 0
        self._body_bytes = 0

    def _line(self, limit: int, too_long: type[ParseError]) -> bytes | None:
        """Remove and return one CRLF-terminated line, without the CRLF.

        Raises ``too_long`` as soon as the buffered part of the line
        exceeds ``limit``, without waiting for its end. Head and trailer
        lines also count towards ``max_header_bytes``.
        """
        end = self._buf.find(b"\n", self._scan)
        if end < 0:
            if len(self._buf) > limit + 1:
                raise too_long(f"line exceeds {limit} bytes")
            self._scan = len(self._buf)
            return None
        if end == 0 or self._buf[end - 1] != 0x0D:
            raise ParseError("bare LF line ending")
        line = bytes(self._buf[: end - 1])
        if len(line) > limit:
            raise too_long(f"line exceeds {limit} bytes")
        del self._buf[: end + 1]
        self._scan = 0
        if self._state is not _State.CHUNK_SIZE:
            self._head_bytes += end + 1
            if self._head_bytes > self.limits.max_header_bytes:
                raise HeadersTooLargeError("header section too large")
        return line

    def _take(self, limit: int) -> bytes:
        chunk = bytes(self._buf[:limit])
        del self._buf[:limit]
        self._remaining -= len(chunk)
        return chunk

    def _start_line(self, line: bytes) -> None:
        parts = line.split(b" ")
        if len(parts) != 3:
            raise ParseError("malformed request line")
        method, target, version = parts
        if not _TOKEN.fullmatch(method):
            raise ParseError("invalid method")
        if not _TARGET.fullmatch(target):
            raise ParseError("invalid request target")
        _check_target_form(method, target)
        self._method = method.decode("ascii")
        self._target = target.decode("ascii")
        self._version = _parse_version(version)
        self._state = _State.HEADERS

    def _header_line(self, line: bytes, into: Headers) -> None:
        if line[0] in b" \t":
            raise ParseError("obsolete line folding")
        name, colon, value = line.partition(b":")
        if not colon or not _TOKEN.fullmatch(name):
            raise ParseError("invalid header field name")
        value = value.strip(b" \t")
        if not _FIELD_VALUE.fullmatch(value):
            raise ParseError("invalid character in header field value")
        if len(into) >= self.limits.max_headers:
            raise HeadersTooLargeError("too many header fields")
        into.add(name.decode("ascii"), value.decode("latin-1"))

    def _finish_head(self) -> RequestHead:
        headers = self._headers
        head = RequestHead(self._method, self._target, self._version, headers)
        if head.version >= (1, 1):
            hosts = headers.getall("host")
            if len(hosts) != 1:
                raise ParseError("an HTTP/1.1 request needs exactly one Host")
        head.keep_alive = self.keep_alive = _keep_alive(head.version, headers)
        if head.version >= (1, 1) and "expect" in headers:
            expectations = headers.get_list("expect")
            if expectations != ["100-continue"]:
                raise ParseError("unsupported expectation", status=417)
            head.expect_continue = True
        protocols = headers.get_list("upgrade")
        if protocols and headers.has_token("connection", "upgrade"):
            head.upgrade = protocols[0]
        if "transfer-encoding" in headers:
            if head.version < (1, 1):
                raise ParseError("Transfer-Encoding in an HTTP/1.0 request")
            if "content-length" in headers:
                raise ParseError("both Transfer-Encoding and Content-Length")
            head.chunked = _is_chunked(headers)
            if not head.chunked:
                raise ParseError("request body length cannot be determined")
            self._state = _State.CHUNK_SIZE
            return head
        head.content_length = _content_length(headers)
        self._remaining = head.content_length or 0
        self._check_body_size(self._remaining)
        self._state = _State.BODY
        return head

    def _check_body_size(self, size: int) -> None:
        limit = self.limits.max_body
        if limit is not None and size > limit:
            raise BodyTooLargeError(f"body exceeds {limit} bytes")

    def _chunk_size_line(self, line: bytes) -> None:
        size, _, extension = line.partition(b";")
        size = size.rstrip(b" \t")
        if not _CHUNK_SIZE.fullmatch(size) or not _FIELD_VALUE.fullmatch(extension):
            raise ParseError("invalid chunk size line")
        self._remaining = int(size, 16)
        self._body_bytes += self._remaining
        self._check_body_size(self._body_bytes)
        self._state = _State.CHUNK_DATA if self._remaining else _State.TRAILERS


def _check_target_form(method: bytes, target: bytes) -> None:
    """RFC 9112 3.2: which request-target form each method may use."""
    if method == b"CONNECT":
        if not _AUTHORITY.fullmatch(target):
            raise ParseError("CONNECT needs an authority-form target")
    elif target == b"*":
        if method != b"OPTIONS":
            raise ParseError("asterisk-form target is only for OPTIONS")
    elif not target.startswith(b"/") and not _ABSOLUTE.fullmatch(target):
        raise ParseError("invalid request target form")


def _keep_alive(version: tuple[int, int], headers: Headers) -> bool:
    """RFC 9112 9.3: 1.1 persists unless closed, 1.0 only on request."""
    tokens = headers.get_list("connection")
    if "close" in tokens:
        return False
    return version >= (1, 1) or "keep-alive" in tokens


def _parse_version(raw: bytes) -> tuple[int, int]:
    match = _VERSION.fullmatch(raw)
    if match is None:
        raise ParseError("malformed HTTP version")
    version = (int(match[1]), int(match[2]))
    if version[0] != 1:
        raise VersionNotSupportedError(f"HTTP/{version[0]} is not supported")
    return version


def _content_length(headers: Headers) -> int | None:
    """The single Content-Length value, accepting identical repeats.

    RFC 9110 lets a recipient collapse ``Content-Length: 5, 5``; differing
    values are the classic request-smuggling vector and are rejected.
    """
    values = {
        v.strip() for raw in headers.getall("content-length") for v in raw.split(",")
    }
    if not values:
        return None
    if len(values) > 1:
        raise ParseError("conflicting Content-Length values")
    text = values.pop()
    if not text.isascii() or not text.isdigit() or len(text) > 18:
        raise ParseError("invalid Content-Length")
    return int(text)


def _is_chunked(headers: Headers) -> bool:
    """Whether Transfer-Encoding ends in chunked; raise for codings we lack.

    Only a lone ``chunked`` is decoded. A list that does not end in
    ``chunked`` leaves the length undetermined (the caller decides what
    that means), anything else names a coding this parser does not
    implement.
    """
    codings = headers.get_list("transfer-encoding")
    if not codings or codings.count("chunked") > 1:
        raise ParseError("invalid Transfer-Encoding")
    if "chunked" in codings and codings[-1] != "chunked":
        raise ParseError("chunked is not the final transfer coding")
    if codings[-1] != "chunked":
        return False
    if len(codings) > 1:
        raise UnsupportedError(f"unsupported transfer coding {codings[0]!r}")
    return True
