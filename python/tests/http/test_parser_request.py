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
