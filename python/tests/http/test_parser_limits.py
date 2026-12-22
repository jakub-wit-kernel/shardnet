# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.http.errors import ParseError
from shardnet.http.parser import (
    EndOfMessage,
    Limits,
    Pending,
    RequestHead,
    RequestParser,
)

from .test_parser_request import body_of, drain

LIMITS = Limits(
    max_line=64,
    max_header_line=40,
    max_header_bytes=200,
    max_headers=4,
    max_body=10,
    max_chunk_line=16,
)


def parse_limited(raw: bytes) -> list[object]:
    parser = RequestParser(LIMITS)
    parser.feed(raw)
    return list(drain(parser))


def status_of(raw: bytes) -> int:
    with pytest.raises(ParseError) as info:
        parse_limited(raw)
    return info.value.status


def request_line(target_len: int) -> bytes:
    return b"GET /" + b"a" * (target_len - 1) + b" HTTP/1.1\r\n"


def test_request_line_at_limit_is_accepted() -> None:
    line = request_line(64 - len("GET  HTTP/1.1"))
    assert len(line) == 66
    assert isinstance(parse_limited(line + b"Host: x\r\n\r\n")[0], RequestHead)


def test_request_line_over_limit_is_414() -> None:
    line = request_line(65 - len("GET  HTTP/1.1"))
    assert status_of(line + b"Host: x\r\n\r\n") == 414


def test_endless_request_line_fails_before_its_end() -> None:
    parser = RequestParser(LIMITS)
    parser.feed(b"GET /" + b"a" * 60)
    assert parser.next_event() is Pending.NEED_DATA
    parser.feed(b"a" * 10)
    with pytest.raises(ParseError) as info:
        parser.next_event()
    assert info.value.status == 414


def test_long_header_line_is_431() -> None:
    raw = b"GET / HTTP/1.1\r\nHost: x\r\nX: " + b"v" * 38 + b"\r\n\r\n"
    assert status_of(raw) == 431


def test_header_line_at_limit_is_accepted() -> None:
    raw = b"GET / HTTP/1.1\r\nHost: x\r\nX: " + b"v" * 37 + b"\r\n\r\n"
    assert isinstance(parse_limited(raw)[0], RequestHead)


def test_too_many_headers_is_431() -> None:
    fields = b"".join(b"X-%d: 1\r\n" % i for i in range(4))
    assert status_of(b"GET / HTTP/1.1\r\nHost: x\r\n" + fields + b"\r\n") == 431


def test_header_section_total_is_431() -> None:
    limits = Limits(max_header_bytes=100)
    parser = RequestParser(limits)
    parser.feed(b"GET / HTTP/1.1\r\nHost: x\r\n" + b"X-Long: " + b"v" * 80 + b"\r\n")
    with pytest.raises(ParseError) as info:
        drain(parser)
    assert info.value.status == 431


def test_content_length_over_limit_is_413_before_the_body() -> None:
    raw = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 11\r\n\r\n"
    assert status_of(raw) == 413


def test_content_length_at_limit_is_accepted() -> None:
    raw = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\n0123456789"
    events = parse_limited(raw)
    assert isinstance(events[-1], EndOfMessage)


def test_chunked_total_over_limit_is_413() -> None:
    head = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
    parser = RequestParser(LIMITS)
    parser.feed(head + b"6\r\nabcdef\r\n")
    assert body_of(drain(parser)) == b"abcdef"
    parser.feed(b"5\r\n")
    with pytest.raises(ParseError) as info:
        drain(parser)
    assert info.value.status == 413


def test_long_chunk_line_is_400() -> None:
    head = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
    assert status_of(head + b"1;" + b"e" * 20 + b"\r\nx\r\n0\r\n\r\n") == 400


def test_trailers_share_the_header_limits() -> None:
    head = b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
    trailers = b"".join(b"T-%d: 1\r\n" % i for i in range(5))
    assert status_of(head + b"0\r\n" + trailers + b"\r\n") == 431


def test_unlimited_body() -> None:
    parser = RequestParser(Limits(max_body=None))
    size = 5 * 1024 * 1024
    parser.feed(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n" % size)
    parser.feed(b"z" * size)
    assert len(body_of(drain(parser))) == size


def test_leading_empty_lines_are_skipped_but_counted() -> None:
    events = parse_limited(b"\r\n\r\nGET / HTTP/1.1\r\nHost: x\r\n\r\n")
    assert isinstance(events[0], RequestHead)
    assert status_of(b"\r\n" * 120 + b"GET / HTTP/1.1\r\n") == 431
