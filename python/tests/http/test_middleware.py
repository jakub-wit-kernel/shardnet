# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import io
import re
from collections.abc import AsyncIterator

import pytest

from shardnet.http.errors import HttpError
from shardnet.http.headers import Headers
from shardnet.http.message import Handler, Request, Response
from shardnet.http.middleware import (
    Middleware,
    access_log,
    chain,
    request_id,
    timing,
)
from shardnet.http.parser import RequestHead


def req(
    method: str = "GET", target: str = "/", headers: list[tuple[str, str]] | None = None
) -> Request:
    fields = Headers([("Host", "h"), *(headers or [])])
    return Request(RequestHead(method, target, (1, 1), fields), client=("1.2.3.4", 5))


async def ok(request: Request) -> Response:
    return Response(b"ok")


async def test_chain_order_is_outermost_first() -> None:
    order: list[str] = []

    def tag(name: str) -> Middleware:
        async def mw(request: Request, call_next: Handler) -> Response:
            order.append(f"{name}>")
            response = await call_next(request)
            order.append(f"<{name}")
            return response

        return mw

    handler = chain(ok, tag("a"), tag("b"))
    assert (await handler(req())).body == b"ok"
    assert order == ["a>", "b>", "<b", "<a"]
    assert chain(ok) is ok


async def test_middleware_can_short_circuit() -> None:
    async def deny(request: Request, call_next: Handler) -> Response:
        return Response(b"denied", status=403)

    assert (await chain(ok, deny)(req())).status == 403


async def test_request_id_is_generated_and_echoed() -> None:
    seen: list[str] = []

    async def handler(request: Request) -> Response:
        seen.append(request.state["request_id"])
        return Response(b"")

    app = chain(handler, request_id(generate=lambda: "gen-1"))
    response = await app(req())
    assert response.headers["x-request-id"] == "gen-1" == seen[0]


async def test_request_id_keeps_well_formed_incoming() -> None:
    app = chain(ok, request_id())
    response = await app(req(headers=[("X-Request-ID", "abc-123")]))
    assert response.headers["x-request-id"] == "abc-123"


async def test_request_id_replaces_unsafe_incoming() -> None:
    app = chain(ok, request_id())
    for bad in ("has space", "x" * 200, "semi;colon"):
        response = await app(req(headers=[("X-Request-ID", bad)]))
        assert re.fullmatch(r"[0-9a-f]{32}", response.headers["x-request-id"])
    untrusting = chain(ok, request_id("X-Trace", trust_incoming=False))
    response = await untrusting(req(headers=[("X-Trace", "abc")]))
    assert response.headers["x-trace"] != "abc"


async def test_timing_header() -> None:
    request = req()
    response = await chain(ok, timing())(request)
    assert re.fullmatch(r"app;dur=\d+\.\d\d", response.headers["server-timing"])
    assert request.state["elapsed_ms"] >= 0


def access_lines(stream: io.StringIO) -> list[str]:
    return [line for line in stream.getvalue().splitlines() if '"' in line]


async def test_access_log_line(log_stream: io.StringIO) -> None:
    app = chain(ok, request_id(generate=lambda: "rid1"), access_log())
    await app(req("GET", "/x?y=1"))
    (line,) = access_lines(log_stream)
    expected = r'1\.2\.3\.4 "GET /x\?y=1 HTTP/1\.1" 200 2 \d+\.\d\dms rid=rid1$'
    assert re.search(expected, line)


async def test_access_log_counts_streamed_bodies(log_stream: io.StringIO) -> None:
    async def streaming(request: Request) -> Response:
        async def gen() -> AsyncIterator[bytes]:
            yield b"abc"
            yield b"defg"

        return Response.streaming(gen())

    response = await chain(streaming, access_log())(req())
    assert access_lines(log_stream) == []
    assert response.stream is not None
    assert b"".join([c async for c in response.stream]) == b"abcdefg"
    (line,) = access_lines(log_stream)
    assert '" 200 7 ' in line


async def test_access_log_records_errors(log_stream: io.StringIO) -> None:
    async def missing(request: Request) -> Response:
        raise HttpError(404)

    async def broken(request: Request) -> Response:
        raise RuntimeError("x")

    with pytest.raises(HttpError):
        await chain(missing, access_log())(req())
    with pytest.raises(RuntimeError):
        await chain(broken, access_log())(req())
    lines = access_lines(log_stream)
    assert '" 404 - ' in lines[0]
    assert '" 500 - ' in lines[1]
