# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import re

from shardnet.http.headers import Headers
from shardnet.http.message import Handler, Request, Response
from shardnet.http.middleware import Middleware, chain, request_id, timing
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
