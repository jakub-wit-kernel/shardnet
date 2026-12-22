# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.bench.wire.base import ProtocolError
from shardnet.bench.wire.http import HttpCodec, HttpParser


def response(status: int = 200, body: bytes = b"", *extra: str) -> bytes:
    head = [f"HTTP/1.1 {status} X", f"Content-Length: {len(body)}", *extra]
    return ("\r\n".join(head) + "\r\n\r\n").encode() + body


def test_get_request() -> None:
    req = HttpCodec("127.0.0.1", 8080, path="/health").request()
    assert req == (
        b"GET /health HTTP/1.1\r\nHost: 127.0.0.1:8080\r\n"
        b"User-Agent: shardnet-bench\r\n\r\n"
    )


def test_post_request_carries_a_body() -> None:
    req = HttpCodec("h", 1, method="post", body_size=5).request()
    assert req.startswith(b"POST / HTTP/1.1\r\n")
    assert b"Content-Length: 5\r\n\r\nrrrrr" in req


def test_custom_headers_replace_defaults() -> None:
    req = HttpCodec(
        "::1", 80, headers=("Host: example.org", "User-Agent: me", "X-Id: 7")
    ).request()
    assert req.count(b"Host:") == 1
    assert b"Host: example.org\r\n" in req
    assert b"shardnet-bench" not in req
    assert b"X-Id: 7\r\n" in req


def test_ipv6_host_header_is_bracketed() -> None:
    assert b"Host: [::1]:80\r\n" in HttpCodec("::1", 80).request()


def test_body_length_headers_are_reserved() -> None:
    with pytest.raises(ValueError, match="length"):
        HttpCodec("h", 1, headers=("Content-Length: 3",))


def test_burst_pipelines_identical_requests() -> None:
    codec = HttpCodec("h", 1)
    assert codec.burst(3) == codec.request() * 3


def test_parses_content_length_responses() -> None:
    parser = HttpParser()
    assert parser.feed(response(200, b"hello")) == ["200"]
    assert parser.feed(response(404) + response(500, b"x")) == ["404", "500"]


def test_parses_responses_split_at_every_byte() -> None:
    data = response(200, b"abc") + response(201, b"") + response(202, b"z" * 10)
    parser = HttpParser()
    out: list[str] = []
    for i in range(len(data)):
        out += parser.feed(data[i : i + 1])
    assert out == ["200", "201", "202"]


@pytest.mark.parametrize(
    "head",
    [
        b"HTTP/2 200 OK",
        b"HTTP/1.1 20 OK",
        b"HTTP/1.1 abc OK",
        b"HTTP/1.1 2000",
        b"SMTP 220 hi",
    ],
)
def test_bad_status_lines(head: bytes) -> None:
    with pytest.raises(ProtocolError, match="status line"):
        HttpParser().feed(head + b"\r\n\r\n")


def test_status_without_reason_is_accepted() -> None:
    assert HttpParser().feed(b"HTTP/1.0 204\r\n\r\n") == ["204"]


def test_bad_header_line() -> None:
    with pytest.raises(ProtocolError, match="header line"):
        HttpParser().feed(b"HTTP/1.1 200 OK\r\nnocolon\r\n\r\n")


@pytest.mark.parametrize("value", [b"-1", b"abc", b"1" * 19, b""])
def test_bad_content_length(value: bytes) -> None:
    with pytest.raises(ProtocolError, match="Content-Length"):
        HttpParser().feed(b"HTTP/1.1 200 OK\r\nContent-Length: " + value + b"\r\n\r\n")


def test_conflicting_content_lengths() -> None:
    with pytest.raises(ProtocolError, match="conflicting"):
        HttpParser().feed(
            b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n"
        )


def test_oversized_header_is_rejected_before_it_completes() -> None:
    parser = HttpParser(max_header=64)
    with pytest.raises(ProtocolError, match="too large"):
        parser.feed(b"HTTP/1.1 200 OK\r\nX: " + b"a" * 100)
