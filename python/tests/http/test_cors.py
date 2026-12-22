# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from shardnet.http.headers import Headers
from shardnet.http.middleware import add_vary, chain, cors

from .test_middleware import ok, req

ORIGIN = "https://app.example"


def preflight(
    method: str = "PUT", headers: str | None = None, origin: str = ORIGIN
) -> list[tuple[str, str]]:
    fields = [("Origin", origin), ("Access-Control-Request-Method", method)]
    if headers is not None:
        fields.append(("Access-Control-Request-Headers", headers))
    return fields


async def test_requests_without_origin_pass_untouched() -> None:
    response = await chain(ok, cors())(req())
    assert "access-control-allow-origin" not in response.headers


async def test_wildcard_origin() -> None:
    response = await chain(ok, cors())(req(headers=[("Origin", ORIGIN)]))
    assert response.headers["access-control-allow-origin"] == "*"
    assert "vary" not in response.headers


async def test_listed_origin_is_echoed_with_vary() -> None:
    app = chain(ok, cors(allow_origins=[ORIGIN + "/"], expose_headers=["X-Total"]))
    response = await app(req(headers=[("Origin", ORIGIN)]))
    assert response.headers["access-control-allow-origin"] == ORIGIN
    assert response.headers["access-control-expose-headers"] == "X-Total"
    assert response.headers["vary"] == "Origin"


async def test_unlisted_origin_gets_no_cors_headers() -> None:
    app = chain(ok, cors(allow_origins=[ORIGIN]))
    response = await app(req(headers=[("Origin", "https://evil.example")]))
    assert response.status == 200
    assert "access-control-allow-origin" not in response.headers
    assert response.headers["vary"] == "Origin"


async def test_credentials_never_use_wildcard() -> None:
    app = chain(ok, cors(allow_credentials=True))
    response = await app(req(headers=[("Origin", ORIGIN)]))
    assert response.headers["access-control-allow-origin"] == ORIGIN
    assert response.headers["access-control-allow-credentials"] == "true"


async def test_preflight_success() -> None:
    app = chain(ok, cors(allow_headers=["Content-Type", "X-Token"], max_age=60))
    response = await app(req("OPTIONS", "/", preflight("put", "content-type, x-token")))
    assert response.status == 204
    h = response.headers
    assert h["access-control-allow-origin"] == "*"
    assert h["access-control-allow-methods"] == "DELETE, GET, HEAD, PATCH, POST, PUT"
    assert h["access-control-allow-headers"] == "content-type, x-token"
    assert h["access-control-max-age"] == "60"
    assert "Access-Control-Request-Method" in h["vary"]


async def test_preflight_any_header() -> None:
    app = chain(ok, cors(allow_headers=["*"], max_age=None))
    response = await app(req("OPTIONS", "/", preflight("GET", "x-anything")))
    assert response.status == 204
    assert "access-control-max-age" not in response.headers


async def test_preflight_refusals() -> None:
    app = chain(ok, cors(allow_origins=[ORIGIN], allow_methods=["GET"]))
    for fields in (
        preflight("DELETE"),
        preflight("GET", "x-custom"),
        preflight("GET", origin="https://other.example"),
    ):
        response = await app(req("OPTIONS", "/", fields))
        assert response.status == 403
        assert "access-control-allow-origin" not in response.headers


async def test_plain_options_reaches_the_app() -> None:
    response = await chain(ok, cors())(req("OPTIONS", "/", [("Origin", ORIGIN)]))
    assert response.body == b"ok"


def test_add_vary_merges() -> None:
    headers = Headers([("Vary", "Accept")])
    add_vary(headers, "Origin", "accept")
    add_vary(headers, "Origin")
    assert headers.getall("vary") == ["Accept, Origin"]
    star = Headers([("Vary", "*")])
    add_vary(star, "Origin")
    assert star.getall("vary") == ["*"]
