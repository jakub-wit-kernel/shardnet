# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
from collections.abc import AsyncIterator

import pytest

from shardnet.http.errors import BodyTooLargeError, HttpError
from shardnet.http.flow import ByteStream
from shardnet.http.headers import Headers
from shardnet.http.message import Request, Response
from shardnet.http.parser import RequestHead


def make_request(
    target: str = "/",
    body: bytes = b"",
    headers: list[tuple[str, str]] | None = None,
    max_body: int | None = 1024,
) -> Request:
    stream = ByteStream()
    stream.feed(body)
    stream.feed_eof()
    head = RequestHead(
        "POST", target, (1, 1), Headers([("Host", "h")] if headers is None else headers)
    )
    return Request(head, stream, max_body=max_body)


def test_path_and_query_are_split() -> None:
    r = make_request("/a%20b/c%2Fd?x=1&y=%20")
    assert r.raw_path == "/a%20b/c%2Fd"
    assert r.path == "/a b/c/d"
    assert r.query_string == "x=1&y=%20"
    assert r.host == "h"


def test_absolute_form_target() -> None:
    r = make_request("http://example.com:8080/p/q?z=9")
    assert r.raw_path == "/p/q"
    assert r.query_string == "z=9"
    assert r.host == "example.com:8080"
    assert make_request("http://example.com").raw_path == "/"


def test_bad_percent_escapes_do_not_raise() -> None:
    assert make_request("/%ff%fe").path == "/��"


async def test_read_is_cached_and_bounded() -> None:
    r = make_request(body=b"hello")
    assert await r.read() == b"hello"
    assert await r.read() == b"hello"
    assert await r.text() == "hello"
    with pytest.raises(BodyTooLargeError):
        await make_request(body=b"x" * 11, max_body=10).read()


async def test_text_rejects_invalid_utf8() -> None:
    with pytest.raises(HttpError) as info:
        await make_request(body=b"\xff").text()
    assert info.value.status == 400


async def test_json_body() -> None:
    ct = [("Content-Type", "application/json; charset=utf-8")]
    assert await make_request(body=b'{"a": [1]}', headers=ct).json() == {"a": [1]}
    vendor = [("Content-Type", "application/vnd.x+json")]
    assert await make_request(body=b"3", headers=vendor).json() == 3


@pytest.mark.parametrize(
    ("body", "content_type", "status"),
    [
        (b"{}", "text/plain", 415),
        (b"{}", "", 415),
        (b"{bad", "application/json", 400),
        (b"\xff", "application/json", 400),
    ],
)
async def test_json_errors(body: bytes, content_type: str, status: int) -> None:
    r = make_request(body=body, headers=[("Content-Type", content_type)])
    with pytest.raises(HttpError) as info:
        await r.json()
    assert info.value.status == status


def test_request_without_body_reads_empty() -> None:
    head = RequestHead("GET", "/", (1, 1), Headers())
    r = Request(head)
    assert r.body.at_eof
    assert repr(r) == "<Request GET />"


def test_response_constructors() -> None:
    r = Response("héllo")
    assert r.body == "héllo".encode()
    assert r.headers["content-type"] == "text/plain; charset=utf-8"
    assert Response(b"raw").headers.get("content-type") is None
    j = Response.json({"k": "ü"}, status=201)
    assert j.status == 201
    assert json.loads(j.body) == {"k": "ü"}
    assert j.headers["content-type"] == "application/json"
    assert Response.html("<p>").headers["content-type"].startswith("text/html")
    assert Response.text("t", status=418).status == 418
    redirect = Response.redirect("/new", status=308)
    assert (redirect.status, redirect.headers["location"]) == (308, "/new")
    with pytest.raises(ValueError, match="redirect"):
        Response.redirect("/x", status=200)


async def test_streaming_response() -> None:
    async def gen() -> AsyncIterator[bytes]:
        yield b"a"
        yield b"b"

    r = Response.streaming(gen(), content_type="text/csv", headers={"X": "1"})
    assert r.stream is not None
    assert [c async for c in r.stream] == [b"a", b"b"]
    assert r.headers["content-type"] == "text/csv"
    assert r.headers["x"] == "1"


def test_error_response_keeps_extra_headers() -> None:
    r = Response.from_error(HttpError(405, headers=[("Allow", "GET")]))
    assert r.status == 405
    assert r.body == b"405 Method Not Allowed\n"
    assert r.headers["allow"] == "GET"
    assert repr(r) == "<Response 405>"
