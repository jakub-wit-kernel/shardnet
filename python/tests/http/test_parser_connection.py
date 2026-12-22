# SPDX-License-Identifier: Apache-2.0
"""Keep-alive, pipelining and end-of-stream handling."""

from __future__ import annotations

import pytest

from shardnet.http.errors import ParseError
from shardnet.http.parser import (
    ConnectionClosed,
    EndOfMessage,
    Pending,
    RequestHead,
    RequestParser,
)

from .test_parser_request import body_of, drain


def first_head(raw: bytes) -> RequestHead:
    parser = RequestParser()
    parser.feed(raw)
    head = parser.next_event()
    assert isinstance(head, RequestHead)
    return head


@pytest.mark.parametrize(
    ("version", "connection", "expected"),
    [
        (b"1.1", b"", True),
        (b"1.1", b"Connection: close\r\n", False),
        (b"1.1", b"Connection: Keep-Alive, CLOSE\r\n", False),
        (b"1.1", b"Connection: upgrade\r\n", True),
        (b"1.0", b"", False),
        (b"1.0", b"Connection: keep-alive\r\n", True),
        (b"1.0", b"Connection: close, keep-alive\r\n", False),
    ],
)
def test_keep_alive_rules(version: bytes, connection: bytes, expected: bool) -> None:
    raw = b"GET / HTTP/" + version + b"\r\nHost: x\r\n" + connection + b"\r\n"
    assert first_head(raw).keep_alive is expected


def test_pipelined_requests_are_parsed_one_at_a_time() -> None:
    parser = RequestParser()
    parser.feed(
        b"GET /1 HTTP/1.1\r\nHost: x\r\n\r\n"
        b"POST /2 HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\nabc"
        b"GET /3 HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
    )
    targets: list[str] = []
    bodies: list[bytes] = []
    while True:
        events = drain(parser)
        head = events[0]
        assert isinstance(head, RequestHead)
        assert isinstance(events[-1], EndOfMessage)
        targets.append(head.target)
        bodies.append(body_of(events))
        assert parser.next_event() is Pending.PAUSED
        if not head.keep_alive:
            break
        parser.start_next()
    assert targets == ["/1", "/2", "/3"]
    assert bodies == [b"", b"abc", b""]
    with pytest.raises(RuntimeError):
        parser.start_next()


def test_paused_parser_keeps_bytes_for_later() -> None:
    parser = RequestParser()
    parser.feed(b"GET /1 HTTP/1.1\r\nHost: x\r\n\r\nGET /2 HTTP/1.1\r\n")
    drain(parser)
    assert parser.buffered == len(b"GET /2 HTTP/1.1\r\n")
    parser.start_next()
    assert parser.next_event() is Pending.NEED_DATA


def test_eof_between_requests_is_clean() -> None:
    parser = RequestParser()
    parser.feed(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
    drain(parser)
    parser.start_next()
    parser.feed_eof()
    assert isinstance(parser.next_event(), ConnectionClosed)
    assert not parser.keep_alive
    with pytest.raises(RuntimeError):
        parser.feed(b"x")


@pytest.mark.parametrize(
    "raw",
    [
        b"GET / HTT",
        b"GET / HTTP/1.1\r\nHost: x\r\n",
        b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n\r\nab",
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nab",
    ],
)
def test_eof_inside_a_request_is_an_error(raw: bytes) -> None:
    parser = RequestParser()
    parser.feed(raw)
    drain(parser)
    parser.feed_eof()
    with pytest.raises(ParseError):
        drain(parser)


def test_take_buffered_after_upgrade() -> None:
    parser = RequestParser()
    parser.feed(
        b"GET /ws HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\n"
        b"Upgrade: websocket\r\n\r\n\x81\x80frame"
    )
    with pytest.raises(RuntimeError):
        parser.take_buffered()
    drain(parser)
    assert parser.take_buffered() == b"\x81\x80frame"
    assert parser.buffered == 0


def test_expect_100_continue() -> None:
    raw = b"PUT / HTTP/1.1\r\nHost: x\r\nExpect: 100-Continue\r\n\r\n"
    assert first_head(raw).expect_continue


def test_expect_is_ignored_on_http10() -> None:
    raw = b"PUT / HTTP/1.0\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n"
    assert not first_head(raw).expect_continue


def test_unknown_expectation_is_417() -> None:
    parser = RequestParser()
    parser.feed(b"PUT / HTTP/1.1\r\nHost: x\r\nExpect: tea\r\n\r\n")
    with pytest.raises(ParseError) as info:
        parser.next_event()
    assert info.value.status == 417


def test_upgrade_needs_the_connection_token() -> None:
    base = b"GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: WebSocket, h2c\r\n"
    assert first_head(base + b"Connection: keep-alive, Upgrade\r\n\r\n").upgrade == (
        "websocket"
    )
    assert first_head(base + b"\r\n").upgrade is None


@pytest.mark.parametrize(
    "line",
    [
        b"OPTIONS * HTTP/1.1",
        b"CONNECT example.com:443 HTTP/1.1",
        b"GET http://example.com/x?y HTTP/1.1",
        b"GET /a/b;c?d=e HTTP/1.1",
    ],
)
def test_request_target_forms(line: bytes) -> None:
    first_head(line + b"\r\nHost: x\r\n\r\n")


@pytest.mark.parametrize(
    "line",
    [
        b"GET * HTTP/1.1",
        b"CONNECT /path HTTP/1.1",
        b"CONNECT example.com HTTP/1.1",
        b"GET example.com/x HTTP/1.1",
        b"GET ?q HTTP/1.1",
    ],
)
def test_bad_request_target_forms(line: bytes) -> None:
    with pytest.raises(ParseError) as info:
        first_head(line + b"\r\nHost: x\r\n\r\n")
    assert info.value.status == 400
