# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.http.headers import Headers
from shardnet.http.parser import (
    Data,
    EndOfMessage,
    Pending,
    RequestHead,
    RequestParser,
    ResponseHead,
    ResponseParser,
)
from shardnet.http.wire import (
    LAST_CHUNK,
    check_field,
    encode_chunk,
    encode_request_head,
    encode_response_head,
    encode_trailers,
)


def test_response_head() -> None:
    raw = encode_response_head(404, Headers([("Content-Length", "0")]))
    assert raw == b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"
    assert encode_response_head(299, Headers()) == b"HTTP/1.1 299 \r\n\r\n"
    assert encode_response_head(200, Headers(), reason="Fine", version=(1, 0)) == (
        b"HTTP/1.0 200 Fine\r\n\r\n"
    )


def test_request_head_round_trips_through_the_parser() -> None:
    raw = encode_request_head("POST", "/a?b", Headers([("Host", "h")]))
    parser = RequestParser()
    parser.feed(raw)
    head = parser.next_event()
    assert isinstance(head, RequestHead)
    assert (head.method, head.target, head.headers["host"]) == ("POST", "/a?b", "h")


def test_chunks_and_trailers_round_trip() -> None:
    head = encode_response_head(200, Headers([("Transfer-Encoding", "chunked")]))
    body = encode_chunk(b"x" * 300) + encode_chunk(b"") + encode_chunk(b"yz")
    parser = ResponseParser()
    parser.feed(head + body + encode_trailers(Headers([("X-Sum", "9")])))
    events = []
    while not isinstance(ev := parser.next_event(), Pending):
        events.append(ev)
    assert isinstance(events[0], ResponseHead)
    assert b"".join(e.data for e in events if isinstance(e, Data)) == b"x" * 300 + b"yz"
    end = events[-1]
    assert isinstance(end, EndOfMessage)
    assert end.trailers["x-sum"] == "9"
    assert encode_chunk(b"abc") == b"3\r\nabc\r\n"
    assert encode_trailers(Headers()) == LAST_CHUNK


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("X", "a\r\nSet-Cookie: evil=1"),
        ("X", "a\nb"),
        ("X", "a\x00"),
        ("Bad Name", "v"),
        ("", "v"),
        ("X:Y", "v"),
        ("X", "snowman ☃"),
    ],
)
def test_unsafe_fields_are_refused(name: str, value: str) -> None:
    with pytest.raises(ValueError, match="header"):
        check_field(name, value)
    with pytest.raises(ValueError, match="header"):
        encode_response_head(200, Headers([(name, value)]))


def test_tab_and_latin1_values_are_allowed() -> None:
    check_field("X", "a\tb caf\xe9")


@pytest.mark.parametrize(
    ("method", "target"), [("GE T", "/"), ("GET", "/a b"), ("GET", ""), ("", "/")]
)
def test_bad_request_lines_are_refused(method: str, target: str) -> None:
    with pytest.raises(ValueError, match="invalid"):
        encode_request_head(method, target, Headers())


def test_bad_status_and_reason_are_refused() -> None:
    with pytest.raises(ValueError, match="status"):
        encode_response_head(99, Headers())
    with pytest.raises(ValueError, match="reason"):
        encode_response_head(200, Headers(), reason="OK\r\nX: y")
