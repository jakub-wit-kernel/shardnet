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


def chunked(status: int, *chunks: bytes, trailers: tuple[str, ...] = ()) -> bytes:
    out = f"HTTP/1.1 {status} OK\r\nTransfer-Encoding: chunked\r\n\r\n".encode()
    for c in chunks:
        out += f"{len(c):x}\r\n".encode() + c + b"\r\n"
    out += b"0\r\n"
    for t in trailers:
        out += t.encode() + b"\r\n"
    return out + b"\r\n"


def test_chunked_responses() -> None:
    data = chunked(200, b"hello", b"x" * 300) + chunked(201) + response(202)
    assert HttpParser().feed(data) == ["200", "201", "202"]


def test_chunked_response_split_at_every_byte() -> None:
    data = chunked(200, b"abc", b"defgh", trailers=("X-Sum: 1",)) + response(204)
    parser = HttpParser()
    out: list[str] = []
    for i in range(len(data)):
        out += parser.feed(data[i : i + 1])
    assert out == ["200", "204"]


def test_chunk_extensions_are_ignored() -> None:
    data = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
    data += b"3;name=value\r\nabc\r\n0\r\n\r\n"
    assert HttpParser().feed(data) == ["200"]


def test_chunked_wins_over_content_length() -> None:
    data = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n"
    data += b"Transfer-Encoding: gzip, chunked\r\n\r\n1\r\na\r\n0\r\n\r\n"
    assert HttpParser().feed(data) == ["200"]


@pytest.mark.parametrize(
    ("body", "match"),
    [
        (b"zz\r\n", "chunk size"),
        (b"-1\r\n", "chunk size"),
        (b"1" * 16 + b"\r\n", "chunk size"),
        (b"1" * 2000, "too long"),
        (b"3\r\nabcXY", "CRLF"),
    ],
)
def test_bad_chunked_framing(body: bytes, match: str) -> None:
    head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
    with pytest.raises(ProtocolError, match=match):
        HttpParser().feed(head + body)


def test_trailers_are_bounded() -> None:
    parser = HttpParser(max_header=100)
    data = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n"
    with pytest.raises(ProtocolError, match="trailers"):
        parser.feed(data + b"X-T: " + b"a" * 60 + b"\r\nX-U: " + b"b" * 60 + b"\r\n")


def test_unknown_final_transfer_coding_is_rejected() -> None:
    with pytest.raises(ProtocolError, match="transfer coding"):
        HttpParser().feed(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n")


def test_interim_responses_are_skipped() -> None:
    data = b"HTTP/1.1 100 Continue\r\n\r\n" + response(200, b"ok")
    assert HttpParser().feed(data) == ["200"]


def test_protocol_switch_is_rejected() -> None:
    with pytest.raises(ProtocolError, match="switched"):
        HttpParser().feed(b"HTTP/1.1 101 Switching Protocols\r\n\r\n")


def test_head_responses_have_no_body() -> None:
    parser = HttpCodec("h", 1, method="HEAD").new_parser()
    data = b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n" * 2
    assert parser.feed(data) == ["200", "200"]


@pytest.mark.parametrize("status", [204, 304])
def test_bodiless_statuses(status: int) -> None:
    data = f"HTTP/1.1 {status} X\r\nContent-Length: 50\r\n\r\n".encode()
    assert HttpParser().feed(data + response(200)) == [str(status), "200"]


def test_connection_close_is_reported() -> None:
    parser = HttpParser()
    assert parser.feed(response(200)) == ["200"]
    assert not parser.close_after
    parser.feed(response(200, b"", "Connection: close"))
    assert parser.close_after


@pytest.mark.parametrize(
    ("version", "header", "closes"),
    [
        ("1.0", "", True),
        ("1.0", "Connection: keep-alive", False),
        ("1.1", "Connection: Keep-Alive, Upgrade", False),
        ("1.1", "Connection: upgrade, close", True),
    ],
)
def test_keep_alive_rules(version: str, header: str, closes: bool) -> None:
    extra = [header] if header else []
    head = [f"HTTP/{version} 200 OK", "Content-Length: 0", *extra]
    parser = HttpParser()
    parser.feed(("\r\n".join(head) + "\r\n\r\n").encode())
    assert parser.close_after is closes


def test_body_delimited_by_close() -> None:
    parser = HttpParser()
    assert parser.feed(b"HTTP/1.1 200 OK\r\n\r\nsome body") == []
    assert parser.close_after
    assert parser.feed(b" and more") == []
    assert parser.eof() == ["200"]
    assert parser.eof() == []


def test_eof_mid_response_completes_nothing() -> None:
    parser = HttpParser()
    parser.feed(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc")
    assert parser.eof() == []


def test_body_size_limits() -> None:
    with pytest.raises(ProtocolError, match="larger than 8"):
        HttpParser(max_body=8).feed(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n")
    head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
    with pytest.raises(ProtocolError, match="larger than 8"):
        HttpParser(max_body=8).feed(head + b"5\r\nabcde\r\n5\r\n")
    parser = HttpParser(max_body=8)
    parser.feed(b"HTTP/1.1 200 OK\r\n\r\n12345")
    with pytest.raises(ProtocolError, match="larger than 8"):
        parser.feed(b"6789")


def test_body_limit_is_per_response() -> None:
    parser = HttpParser(max_body=4)
    assert parser.feed(response(200, b"abcd") * 3) == ["200"] * 3
