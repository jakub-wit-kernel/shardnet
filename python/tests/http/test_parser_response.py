# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.http.errors import ParseError
from shardnet.http.parser import (
    ConnectionClosed,
    Data,
    EndOfMessage,
    Limits,
    Pending,
    ResponseHead,
    ResponseParser,
)

ResponseEvent = ResponseHead | Data | EndOfMessage | ConnectionClosed


def drain(parser: ResponseParser) -> list[ResponseEvent]:
    events: list[ResponseEvent] = []
    while True:
        ev = parser.next_event()
        if isinstance(ev, Pending):
            return events
        events.append(ev)


def parse(raw: bytes, method: str = "GET", eof: bool = False) -> list[ResponseEvent]:
    parser = ResponseParser(method=method)
    parser.feed(raw)
    if eof:
        parser.feed_eof()
    return drain(parser)


def body(events: list[ResponseEvent]) -> bytes:
    return b"".join(e.data for e in events if isinstance(e, Data))


def head(events: list[ResponseEvent]) -> ResponseHead:
    heads = [e for e in events if isinstance(e, ResponseHead)]
    return heads[-1]


def test_fixed_length_response() -> None:
    events = parse(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi")
    h = head(events)
    assert (h.status, h.reason, h.version) == (200, "OK", (1, 1))
    assert h.keep_alive
    assert body(events) == b"hi"
    assert isinstance(events[-1], EndOfMessage)


def test_reason_phrase_may_be_empty_or_missing() -> None:
    assert head(parse(b"HTTP/1.1 204 \r\n\r\n")).reason == ""
    assert head(parse(b"HTTP/1.1 204\r\n\r\n")).reason == ""
    assert head(parse(b"HTTP/1.1 404 Not  Found\r\n\r\n")).reason == "Not  Found"


def test_chunked_response_with_trailers() -> None:
    events = parse(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
        b"3\r\nabc\r\n0\r\nX-Sum: 1\r\n\r\n"
    )
    assert head(events).chunked
    assert body(events) == b"abc"
    end = events[-1]
    assert isinstance(end, EndOfMessage)
    assert end.trailers["x-sum"] == "1"


def test_body_until_close() -> None:
    parser = ResponseParser()
    parser.feed(b"HTTP/1.1 200 OK\r\n\r\nsome")
    events = drain(parser)
    assert not head(events).keep_alive
    assert body(events) == b"some"
    parser.feed(b" more")
    assert body(drain(parser)) == b" more"
    parser.feed_eof()
    assert isinstance(parser.next_event(), EndOfMessage)


def test_until_close_respects_body_limit() -> None:
    parser = ResponseParser(Limits(max_body=4))
    parser.feed(b"HTTP/1.0 200 OK\r\n\r\nabcde")
    with pytest.raises(ParseError) as info:
        drain(parser)
    assert info.value.status == 413


@pytest.mark.parametrize(
    ("status", "method"),
    [(b"204 No Content", "GET"), (b"304 Not Modified", "GET"), (b"200 OK", "HEAD")],
)
def test_responses_without_body(status: bytes, method: str) -> None:
    raw = b"HTTP/1.1 " + status + b"\r\nContent-Length: 50\r\n\r\n"
    events = parse(raw + b"HTTP/1.1 200 OK\r\n", method=method)
    assert isinstance(events[-1], EndOfMessage)
    assert body(events) == b""


def test_head_response_with_chunked_header_has_no_body() -> None:
    raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
    events = parse(raw, method="head")
    assert isinstance(events[-1], EndOfMessage)


def test_interim_responses_precede_the_final_one() -> None:
    events = parse(
        b"HTTP/1.1 100 Continue\r\n\r\n"
        b"HTTP/1.1 103 Early Hints\r\nLink: </a.css>\r\n\r\n"
        b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n"
    )
    statuses = [e.status for e in events if isinstance(e, ResponseHead)]
    assert statuses == [100, 103, 201]
    assert isinstance(events[-1], EndOfMessage)


def test_switching_protocols_ends_http() -> None:
    parser = ResponseParser()
    parser.feed(
        b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
        b"Connection: Upgrade\r\n\r\n\x81\x02hi"
    )
    (h,) = drain(parser)
    assert isinstance(h, ResponseHead)
    assert h.status == 101
    assert parser.switched
    assert not parser.keep_alive
    assert parser.take_buffered() == b"\x81\x02hi"


def test_connect_success_is_a_tunnel() -> None:
    parser = ResponseParser(method="CONNECT")
    parser.feed(b"HTTP/1.1 200 Connection Established\r\n\r\nraw")
    drain(parser)
    assert parser.switched
    assert parser.take_buffered() == b"raw"


def test_transfer_encoding_overrides_length_but_closes() -> None:
    events = parse(
        b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nTransfer-Encoding: chunked\r\n\r\n"
        b"1\r\nz\r\n0\r\n\r\n"
    )
    assert body(events) == b"z"
    assert not head(events).keep_alive


def test_non_chunked_transfer_coding_reads_until_close() -> None:
    events = parse(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\nzz", eof=True)
    assert body(events) == b"zz"
    assert isinstance(events[-1], EndOfMessage)


def test_keep_alive_sequence_with_methods() -> None:
    parser = ResponseParser(method="HEAD")
    parser.feed(
        b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n"
        b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"
    )
    assert body(drain(parser)) == b""
    parser.start_next("GET")
    assert body(drain(parser)) == b"abc"


def test_http10_response_closes_unless_keep_alive() -> None:
    assert not head(parse(b"HTTP/1.0 200 OK\r\nContent-Length: 0\r\n\r\n")).keep_alive
    raw = b"HTTP/1.0 200 OK\r\nConnection: keep-alive\r\nContent-Length: 0\r\n\r\n"
    assert head(parse(raw)).keep_alive


def test_eof_before_any_response() -> None:
    events = parse(b"", eof=True)
    assert isinstance(events[0], ConnectionClosed)


def test_eof_inside_fixed_length_body() -> None:
    with pytest.raises(ParseError):
        parse(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nab", eof=True)


@pytest.mark.parametrize(
    "line",
    [
        b"HTTP/1.1 20 OK",
        b"HTTP/1.1 2000 OK",
        b"HTTP/1.1 099 Low",
        b"HTTP/1.1 abc OK",
        b"HTTP/1.1",
        b"HTTP/1.1 200 O\x00K",
        b"ICY 200 OK",
    ],
)
def test_malformed_status_lines(line: bytes) -> None:
    with pytest.raises(ParseError):
        parse(line + b"\r\n\r\n")


def test_long_status_line_is_a_plain_parse_error() -> None:
    parser = ResponseParser(Limits(max_line=20))
    parser.feed(b"HTTP/1.1 200 " + b"x" * 30)
    with pytest.raises(ParseError) as info:
        parser.next_event()
    assert info.value.status == 400
