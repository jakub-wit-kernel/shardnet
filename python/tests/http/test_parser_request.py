# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.http.errors import ParseError
from shardnet.http.parser import (
    Data,
    EndOfMessage,
    Event,
    Pending,
    RequestHead,
    RequestParser,
)


def drain(parser: RequestParser) -> list[Event]:
    events: list[Event] = []
    while True:
        ev = parser.next_event()
        if isinstance(ev, Pending):
            return events
        events.append(ev)


def parse(raw: bytes) -> list[Event]:
    parser = RequestParser()
    parser.feed(raw)
    return drain(parser)


def body_of(events: list[Event]) -> bytes:
    return b"".join(e.data for e in events if isinstance(e, Data))


def test_simple_get() -> None:
    events = parse(b"GET /a?b=1 HTTP/1.1\r\nHost: x\r\nAccept: */*\r\n\r\n")
    head, end = events
    assert isinstance(head, RequestHead)
    assert head.method == "GET"
    assert head.target == "/a?b=1"
    assert head.version == (1, 1)
    assert head.headers.items() == [("Host", "x"), ("Accept", "*/*")]
    assert isinstance(end, EndOfMessage)


def test_need_data_until_head_complete() -> None:
    parser = RequestParser()
    parser.feed(b"GET / HTTP/1.1\r\nHost: x\r\n")
    assert parser.next_event() is Pending.NEED_DATA
    parser.feed(b"\r\n")
    assert isinstance(parser.next_event(), RequestHead)
    assert isinstance(parser.next_event(), EndOfMessage)
    assert parser.next_event() is Pending.PAUSED


def test_content_length_body() -> None:
    events = parse(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello")
    assert isinstance(events[0], RequestHead)
    assert events[0].content_length == 5
    assert body_of(events) == b"hello"
    assert isinstance(events[-1], EndOfMessage)


def test_body_arrives_in_pieces() -> None:
    parser = RequestParser()
    parser.feed(b"PUT / HTTP/1.1\r\nHost: x\r\nContent-Length: 6\r\n\r\nab")
    events = drain(parser)
    assert body_of(events) == b"ab"
    assert parser.next_event() is Pending.NEED_DATA
    parser.feed(b"cdefEXTRA")
    events = drain(parser)
    assert body_of(events) == b"cdef"
    assert isinstance(events[-1], EndOfMessage)


def test_header_value_whitespace_is_trimmed() -> None:
    (head, _) = parse(b"GET / HTTP/1.1\r\nHost:   x \t\r\nX-Empty:\r\n\r\n")
    assert isinstance(head, RequestHead)
    assert head.headers["host"] == "x"
    assert head.headers["x-empty"] == ""


def test_obs_text_is_kept_as_latin1() -> None:
    (head, _) = parse(b"GET / HTTP/1.1\r\nHost: x\r\nX-N: caf\xe9\r\n\r\n")
    assert isinstance(head, RequestHead)
    assert head.headers["x-n"] == "caf\xe9"


def test_http10_needs_no_host() -> None:
    (head, _) = parse(b"GET / HTTP/1.0\r\n\r\n")
    assert isinstance(head, RequestHead)
    assert head.version == (1, 0)


@pytest.mark.parametrize(
    "raw",
    [
        b"GET /\r\n\r\n",
        b"GET  / HTTP/1.1\r\nHost: x\r\n\r\n",
        b"GET / HTTP/1.1 \r\nHost: x\r\n\r\n",
        b"G(T / HTTP/1.1\r\nHost: x\r\n\r\n",
        b"GET /a\x7fb HTTP/1.1\r\nHost: x\r\n\r\n",
        b"GET / HTTP/1.x\r\nHost: x\r\n\r\n",
        b"GET / http/1.1\r\nHost: x\r\n\r\n",
        b"GET / HTTP/1.1\nHost: x\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: x\n\r\n",
        b"GET / HTTP/1.1\r\nHost : x\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: x\r\nNoColon\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: x\r\n: empty\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: x\r\nX: a\x00b\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: x\r\nX: a\rb\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: x\r\nX: a\r\n folded\r\n\r\n",
        b"GET / HTTP/1.1\r\n\tHost: x\r\n\r\n",
        b"GET / HTTP/1.1\r\n\r\n",
        b"GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: +5\r\n\r\n",
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0x5\r\n\r\n",
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: \r\n\r\n",
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 99999999999999999999\r\n\r\n",
    ],
)
def test_malformed_requests_are_400(raw: bytes) -> None:
    with pytest.raises(ParseError) as info:
        parse(raw)
    assert info.value.status == 400


@pytest.mark.parametrize("version", [b"HTTP/2.0", b"HTTP/0.9", b"HTTP/3.0"])
def test_other_major_versions_are_505(version: bytes) -> None:
    with pytest.raises(ParseError) as info:
        parse(b"GET / " + version + b"\r\nHost: x\r\n\r\n")
    assert info.value.status == 505


def test_start_next_requires_a_finished_message() -> None:
    parser = RequestParser()
    parser.feed(b"GET / HTTP/1.1\r\n")
    drain(parser)
    with pytest.raises(RuntimeError):
        parser.start_next()


CHUNKED_HEAD = b"POST /up HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"


def test_chunked_body() -> None:
    events = parse(CHUNKED_HEAD + b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n")
    head = events[0]
    assert isinstance(head, RequestHead)
    assert head.chunked
    assert head.content_length is None
    assert body_of(events) == b"hello world"
    end = events[-1]
    assert isinstance(end, EndOfMessage)
    assert len(end.trailers) == 0


def test_chunk_sizes_are_hex_with_extensions() -> None:
    raw = CHUNKED_HEAD + b"A;name=value\r\n0123456789\r\n1F \r\n" + b"x" * 31
    raw += b"\r\n0;last\r\n\r\n"
    assert body_of(parse(raw)) == b"0123456789" + b"x" * 31


def test_chunked_trailers() -> None:
    events = parse(CHUNKED_HEAD + b"1\r\na\r\n0\r\nDigest: abc\r\nX-T: 1\r\n\r\n")
    end = events[-1]
    assert isinstance(end, EndOfMessage)
    assert end.trailers.items() == [("Digest", "abc"), ("X-T", "1")]
    head = events[0]
    assert isinstance(head, RequestHead)
    assert "digest" not in head.headers


def test_chunked_waits_for_more_data() -> None:
    parser = RequestParser()
    parser.feed(CHUNKED_HEAD + b"4\r\nab")
    events = drain(parser)
    assert body_of(events) == b"ab"
    parser.feed(b"cd\r")
    assert body_of(drain(parser)) == b"cd"
    parser.feed(b"\n0\r\n\r")
    assert drain(parser) == []
    parser.feed(b"\n")
    assert isinstance(drain(parser)[-1], EndOfMessage)


@pytest.mark.parametrize(
    "body",
    [
        b"g\r\nx\r\n0\r\n\r\n",
        b"-1\r\nx\r\n0\r\n\r\n",
        b"0x1\r\nx\r\n0\r\n\r\n",
        b" 1\r\nx\r\n0\r\n\r\n",
        b"\r\n",
        b"11111111111111111\r\n",
        b"1\r\nxy\r\n0\r\n\r\n",
        b"1;a\x00b\r\nx\r\n0\r\n\r\n",
        b"0\r\nBad Trailer: x\r\n\r\n",
        b"1\nx\r\n0\r\n\r\n",
    ],
)
def test_malformed_chunked_bodies_are_400(body: bytes) -> None:
    with pytest.raises(ParseError) as info:
        parse(CHUNKED_HEAD + body)
    assert info.value.status == 400
