# SPDX-License-Identifier: Apache-2.0
"""Traffic policies: access lists, allowed methods, rate and size limits."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

from shardnet.http.agent import HttpClient
from shardnet.http.message import Request, Response

from ..http.helpers import open_client
from .helpers import (
    RunningGateway,
    client,
    running_gateway,
    upstream_server,
    upstream_toml,
)


async def ok(request: Request) -> Response:
    body = await request.read()
    return Response(f"ok {len(body)}".encode())


@contextlib.asynccontextmanager
async def gateway(
    routes: str, prelude: str = ""
) -> AsyncIterator[tuple[RunningGateway, HttpClient]]:
    async with (
        upstream_server(ok) as up,
        running_gateway(prelude + upstream_toml("u", up.port) + routes) as gw,
        client() as http,
    ):
        yield gw, http


async def status_of(http: HttpClient, url: str, **kwargs: object) -> int:
    response = await http.get(url, **kwargs)
    await response.read()
    return response.status


async def test_global_deny_list() -> None:
    routes = '[[routes]]\nname = "r"\nupstream = "u"\n'
    async with gateway(routes, '[access]\ndeny = ["127.0.0.0/8"]\n') as (gw, http):
        response = await http.get(gw.url("/"))
        body = await response.json()
    assert response.status == 403
    assert body["error"]["detail"] == "client address is not allowed"


async def test_global_allow_list_admits_only_members() -> None:
    routes = '[[routes]]\nname = "r"\nupstream = "u"\n'
    async with gateway(routes, '[access]\nallow = ["10.0.0.0/8"]\n') as (gw, http):
        assert await status_of(http, gw.url("/")) == 403
    async with gateway(routes, '[access]\nallow = ["127.0.0.1", "::1"]\n') as (
        gw,
        http,
    ):
        assert await status_of(http, gw.url("/")) == 200


async def test_route_access_lists() -> None:
    routes = """
[[routes]]
name = "admin"
upstream = "u"
path_prefix = "/admin"
allow = ["10.0.0.0/8"]

[[routes]]
name = "blocked"
upstream = "u"
path_prefix = "/blocked"
allow = ["127.0.0.0/8"]
deny = ["127.0.0.1/32"]

[[routes]]
name = "public"
upstream = "u"
"""
    async with gateway(routes) as (gw, http):
        assert await status_of(http, gw.url("/admin/x")) == 403
        assert await status_of(http, gw.url("/blocked")) == 403
        assert await status_of(http, gw.url("/public")) == 200
        text = gw.metrics.render()
    assert 'gateway_rejected_total{route="admin",reason="access"} 1' in text


async def test_trusted_proxy_header_decides_the_client_address() -> None:
    routes = '[[routes]]\nname = "r"\nupstream = "u"\ndeny = ["203.0.113.0/24"]\n'
    trusted = 'trusted_proxies = ["127.0.0.1/32"]\n'
    async with gateway(routes, trusted) as (gw, http):
        assert (
            await status_of(
                http, gw.url("/"), headers={"X-Forwarded-For": "203.0.113.9"}
            )
            == 403
        )
        assert (
            await status_of(
                http, gw.url("/"), headers={"X-Forwarded-For": "198.51.100.1"}
            )
            == 200
        )
    # Without trust the header is ignored and the peer address is used.
    async with gateway(routes) as (gw, http):
        assert (
            await status_of(
                http, gw.url("/"), headers={"X-Forwarded-For": "203.0.113.9"}
            )
            == 200
        )


async def test_allowed_methods_answer_405_with_allow() -> None:
    routes = (
        '[[routes]]\nname = "r"\nupstream = "u"\nallowed_methods = ["GET", "head"]\n'
    )
    async with gateway(routes) as (gw, http):
        response = await http.post(gw.url("/"), body=b"x")
        await response.read()
        assert await status_of(http, gw.url("/")) == 200
    assert response.status == 405
    assert response.headers.get("allow") == "GET, HEAD"


async def test_method_match_falls_through_to_later_routes() -> None:
    routes = """
[[routes]]
name = "reads"
upstream = "u"
methods = ["GET"]
allowed_methods = ["GET"]

[[routes]]
name = "writes"
upstream = "u"
allowed_methods = ["POST"]
"""
    async with gateway(routes) as (gw, http):
        post = await http.post(gw.url("/"), body=b"abc")
        assert await post.read() == b"ok 3"
        delete = await http.delete(gw.url("/"))
        await delete.read()
    assert delete.status == 405
    assert delete.headers.get("allow") == "POST"


async def test_trusted_peer_forwarding_chain_is_extended() -> None:
    async def show(request: Request) -> Response:
        return Response((request.headers.get("x-forwarded-for") or "").encode())

    async with (
        upstream_server(show) as up,
        running_gateway(
            'trusted_proxies = ["127.0.0.0/8"]\n'
            + upstream_toml("u", up.port)
            + '[[routes]]\nname = "r"\nupstream = "u"\n'
        ) as gw,
        open_client(gw.port) as raw,
    ):
        response = await raw.request(
            b"GET / HTTP/1.1\r\nHost: h\r\nX-Forwarded-For: 198.51.100.7\r\n\r\n"
        )
    assert response.body == b"198.51.100.7, 127.0.0.1"


LIMITS = """
[[rate_limits]]
name = "per-ip"
limit = 2
period = "1h"

[[rate_limits]]
name = "per-key"
algorithm = "sliding_window"
limit = 1
period = "1h"
key = "header:X-Api-Key"

[[rate_limits]]
name = "whole-route"
limit = 3
period = "1h"
key = "route"
"""

LIMITED_ROUTES = """
[[routes]]
name = "ip"
upstream = "u"
path_prefix = "/ip"
rate_limit = "per-ip"

[[routes]]
name = "key"
upstream = "u"
path_prefix = "/key"
rate_limit = "per-key"

[[routes]]
name = "route"
upstream = "u"
path_prefix = "/route"
rate_limit = "whole-route"
"""


async def test_rate_limit_by_client_address() -> None:
    async with gateway(LIMITED_ROUTES, LIMITS) as (gw, http):
        statuses = [await status_of(http, gw.url("/ip")) for _ in range(3)]
        response = await http.get(gw.url("/ip"))
        body = await response.json()
        text = gw.metrics.render()
    assert statuses == [200, 200, 429]
    assert response.status == 429
    assert body["error"]["detail"] == "rate limit exceeded"
    # Two requests an hour: the next token is half an hour away.
    assert response.headers.get("retry-after") == "1800"
    assert 'gateway_rejected_total{route="ip",reason="rate_limit"} 2' in text


async def test_rate_limit_by_header_value() -> None:
    async with gateway(LIMITED_ROUTES, LIMITS) as (gw, http):
        a1 = await status_of(http, gw.url("/key"), headers={"X-Api-Key": "a"})
        a2 = await status_of(http, gw.url("/key"), headers={"X-Api-Key": "a"})
        b1 = await status_of(http, gw.url("/key"), headers={"X-Api-Key": "b"})
        anonymous = await status_of(http, gw.url("/key"))
    assert (a1, a2, b1, anonymous) == (200, 429, 200, 200)


async def test_rate_limit_for_a_whole_route() -> None:
    async with gateway(LIMITED_ROUTES, LIMITS) as (gw, http):
        statuses = [
            await status_of(http, gw.url("/route"), headers={"X-Api-Key": str(i)})
            for i in range(4)
        ]
        other = await status_of(http, gw.url("/ip"))
    assert statuses == [200, 200, 200, 429]
    assert other == 200


SIZED = """
[[routes]]
name = "small"
upstream = "u"
path_prefix = "/small"
max_body = "1KiB"

[[routes]]
name = "unlimited"
upstream = "u"
max_body = 0
"""


async def test_declared_oversized_body_is_refused_up_front() -> None:
    async with gateway(SIZED) as (gw, http):
        response = await http.post(gw.url("/small"), body=b"x" * 1025)
        body = await response.json()
        pool = next(iter(gw.state.pools.values()))
        assert pool.opened == 0
        fits = await http.post(gw.url("/small"), body=b"x" * 1024)
        assert await fits.read() == b"ok 1024"
    assert response.status == 413
    assert body["error"]["detail"] == "request body exceeds 1024 bytes"


async def test_streamed_oversized_body_is_cut_off() -> None:
    async def chunks() -> AsyncIterator[bytes]:
        for _ in range(8):
            yield b"y" * 512

    async with gateway(SIZED) as (gw, http):
        response = await http.post(gw.url("/small"), body=chunks())
        await response.read()
        text = gw.metrics.render()
    assert response.status == 413
    assert 'gateway_rejected_total{route="small",reason="body_size"} 1' in text


async def test_zero_max_body_means_unlimited() -> None:
    async with gateway(SIZED) as (gw, http):
        response = await http.post(gw.url("/big"), body=b"z" * (2 << 20))
        assert await response.read() == f"ok {2 << 20}".encode()
