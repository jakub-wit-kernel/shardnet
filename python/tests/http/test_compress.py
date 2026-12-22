# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import gzip
import zlib
from collections.abc import AsyncIterator

import pytest

from shardnet.http.compress import compression, negotiate
from shardnet.http.message import Handler, Request, Response
from shardnet.http.middleware import chain

from .helpers import serve
from .test_middleware import req

TEXT = ("lorem ipsum dolor sit amet " * 100).encode()


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        (None, None),
        ("", None),
        ("gzip", "gzip"),
        ("deflate", "deflate"),
        ("deflate, gzip", "gzip"),
        ("gzip;q=0.5, deflate", "deflate"),
        ("gzip;q=0, deflate;q=0", None),
        ("*", "gzip"),
        ("*;q=0.1, gzip;q=0", "deflate"),
        ("br", None),
        ("identity", None),
        ("GZIP; q=0.9", "gzip"),
        ("gzip;q=abc", None),
        ("gzip;q=2", None),
    ],
)
def test_negotiate(header: str | None, expected: str | None) -> None:
    assert negotiate(header) == expected


def app_returning(response: Response) -> Handler:
    async def handler(request: Request) -> Response:
        return response

    return chain(handler, compression(min_size=100))


async def test_gzip_bytes_body() -> None:
    response = Response(TEXT, content_type="text/plain", headers=[("ETag", '"v1"')])
    out = await app_returning(response)(req(headers=[("Accept-Encoding", "gzip")]))
    assert out.headers["content-encoding"] == "gzip"
    assert out.headers["vary"] == "Accept-Encoding"
    assert out.headers["etag"] == 'W/"v1"'
    assert gzip.decompress(out.body) == TEXT
    assert len(out.body) < len(TEXT)


async def test_deflate_is_zlib_format() -> None:
    response = Response.json({"k": "v" * 500})
    out = await app_returning(response)(req(headers=[("Accept-Encoding", "deflate")]))
    assert out.headers["content-encoding"] == "deflate"
    assert zlib.decompress(out.body).startswith(b'{"k"')


async def test_small_stream_of_known_length_is_left_alone() -> None:
    async def gen() -> AsyncIterator[bytes]:
        yield b"tiny"

    response = Response.streaming(
        gen(), content_type="text/plain", headers=[("Content-Length", "4")]
    )
    out = await app_returning(response)(req(headers=[("Accept-Encoding", "gzip")]))
    assert "content-encoding" not in out.headers
    assert out.headers["content-length"] == "4"
    assert out.headers["vary"] == "Accept-Encoding"
    assert out.stream is not None
    assert [chunk async for chunk in out.stream] == [b"tiny"]


async def test_streamed_body_is_compressed_incrementally() -> None:
    async def gen() -> AsyncIterator[bytes]:
        for _ in range(5):
            yield TEXT

    response = Response.streaming(gen(), content_type="text/event-stream")
    response.headers["Content-Length"] = str(len(TEXT) * 5)
    out = await app_returning(response)(req(headers=[("Accept-Encoding", "gzip")]))
    assert "content-length" not in out.headers
    assert out.stream is not None
    parts = [chunk async for chunk in out.stream]
    assert len(parts) == 6
    decoder = zlib.decompressobj(31)
    # Each part decodes on its own thanks to the sync flush.
    assert decoder.decompress(parts[0]) == TEXT
    assert gzip.decompress(b"".join(parts)) == TEXT * 5


@pytest.mark.parametrize(
    "response",
    [
        Response(b"x" * 50, content_type="text/plain"),
        Response(TEXT, content_type="image/png"),
        Response(TEXT),
        Response(TEXT, content_type="text/plain", headers=[("Content-Encoding", "br")]),
        Response(TEXT, status=206, content_type="text/plain"),
        Response(
            TEXT, content_type="text/plain", headers=[("Cache-Control", "no-transform")]
        ),
    ],
)
async def test_left_uncompressed(response: Response) -> None:
    body = response.body
    out = await app_returning(response)(req(headers=[("Accept-Encoding", "gzip")]))
    assert out.body == body
    assert out.headers.get("content-encoding") in (None, "br")


async def test_vary_even_without_accept_encoding() -> None:
    out = await app_returning(Response(TEXT, content_type="text/html"))(req())
    assert out.body == TEXT
    assert out.headers["vary"] == "Accept-Encoding"


@pytest.mark.parametrize(
    ("content_type", "expected"),
    [("application/vnd.api+json", True), ("image/svg+xml", True), ("video/mp4", False)],
)
async def test_type_matching(content_type: str, expected: bool) -> None:
    out = await app_returning(Response(TEXT, content_type=content_type))(
        req(headers=[("Accept-Encoding", "gzip")])
    )
    assert ("content-encoding" in out.headers) is expected


async def test_compressed_over_the_wire() -> None:
    async def handler(request: Request) -> Response:
        return Response(TEXT, content_type="text/plain")

    app = chain(handler, compression())
    async with serve(app) as (_server, client):
        r = await client.request(
            b"GET / HTTP/1.1\r\nHost: t\r\nAccept-Encoding: gzip\r\n\r\n"
        )
        assert r.header("content-encoding") == "gzip"
        assert r.header("content-length") == str(len(r.body))
        assert gzip.decompress(r.body) == TEXT
