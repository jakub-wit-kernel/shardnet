# SPDX-License-Identifier: Apache-2.0
"""Forwarding through the gateway: routing, rewriting and header handling."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
from collections.abc import AsyncIterator

import pytest

from shardnet.http.agent import HttpClient
from shardnet.http.message import Handler, Request, Response

from ..http.helpers import open_client
from .helpers import (
    RawUpstream,
    RunningGateway,
    client,
    read_head,
    running_gateway,
    upstream_server,
    upstream_toml,
)


async def echo(request: Request) -> Response:
    """Describe the request as the upstream saw it."""
    body = await request.read()
    return Response.json(
        {
            "method": request.method,
            "target": request.target,
            "headers": request.headers.items(),
            "body": body.decode("latin-1"),
        }
    )


def seen(data: dict[str, object], name: str) -> list[str]:
    headers = data["headers"]
    assert isinstance(headers, list)
    return [v for k, v in headers if k.lower() == name.lower()]


ROUTES = """
[[routes]]
name = "strip"
upstream = "echo"
path_prefix = "/strip"
strip_prefix = true

[[routes]]
name = "rewrite"
upstream = "echo"
path_prefix = "/old"
rewrite_prefix = "/new/v2"
host_header = "endpoint"

[[routes]]
name = "fixed-host"
upstream = "echo"
path = "/fixed"
host_header = "rewrite"
host_rewrite = "internal.example"

[[routes]]
name = "all"
upstream = "echo"
"""


@contextlib.asynccontextmanager
async def proxied(
    handler: Handler = echo,
) -> AsyncIterator[tuple[RunningGateway, HttpClient, int]]:
    """A gateway with ROUTES in front of one upstream running ``handler``."""
    async with (
        upstream_server(handler) as up,
        running_gateway(upstream_toml("echo", up.port) + ROUTES) as gw,
        client() as http,
    ):
        yield gw, http, up.port


async def test_requests_are_forwarded_with_forwarding_headers() -> None:
    raw = b"GET /a/b?x=1 HTTP/1.1\r\nHost: site.test\r\n\r\n"
    async with proxied() as (gw, _, _), open_client(gw.port) as raw_client:
        response = await raw_client.request(raw)
    data = json.loads(response.body)
    assert response.status == 200
    assert data["target"] == "/a/b?x=1"
    assert seen(data, "host") == ["site.test"]
    assert seen(data, "x-forwarded-for") == ["127.0.0.1"]
    assert seen(data, "x-forwarded-proto") == ["http"]
    assert seen(data, "x-forwarded-host") == ["site.test"]
    assert seen(data, "via") == ["1.1 shardnet-gateway"]
    (rid,) = seen(data, "x-request-id")
    assert re.fullmatch(r"[0-9a-f]{32}", rid)
    assert response.header("x-request-id") == rid
    assert response.header("via") == "1.1 shardnet-gateway"


async def test_incoming_request_id_is_kept() -> None:
    async with proxied() as (gw, http, _):
        response = await http.get(gw.url("/"), headers={"X-Request-ID": "req-42"})
        data = await response.json()
    assert seen(data, "x-request-id") == ["req-42"]
    assert response.headers.get("x-request-id") == "req-42"


async def test_prefix_stripping_and_rewriting() -> None:
    async with proxied() as (gw, http, port):
        stripped = await (await http.get(gw.url("/strip/users/7?q=a%20b"))).json()
        root = await (await http.get(gw.url("/strip"))).json()
        rewritten = await (await http.get(gw.url("/old/x"))).json()
        normalised = await (await http.get(gw.url("/strip/a/../b/./c"))).json()
    assert stripped["target"] == "/users/7?q=a%20b"
    assert root["target"] == "/"
    assert rewritten["target"] == "/new/v2/x"
    assert seen(rewritten, "host") == [f"127.0.0.1:{port}"]
    assert normalised["target"] == "/b/c"


async def test_host_rewrite_policy() -> None:
    async with proxied() as (gw, http, _):
        data = await (await http.get(gw.url("/fixed"))).json()
        assert seen(data, "x-forwarded-host") == [f"127.0.0.1:{gw.port}"]
    assert seen(data, "host") == ["internal.example"]


async def test_request_bodies_are_forwarded() -> None:
    async def parts() -> AsyncIterator[bytes]:
        for piece in (b"chunk-1 ", b"chunk-2"):
            yield piece

    async with proxied() as (gw, http, _):
        fixed = await (await http.post(gw.url("/"), body=b"hello")).json()
        streamed = await (await http.post(gw.url("/"), body=parts())).json()
    assert fixed["body"] == "hello"
    assert seen(fixed, "content-length") == ["5"]
    assert streamed["body"] == "chunk-1 chunk-2"
    assert seen(streamed, "transfer-encoding") == ["chunked"]


async def test_hop_by_hop_request_fields_are_not_forwarded() -> None:
    raw = (
        b"GET / HTTP/1.1\r\nHost: h\r\n"
        b"Connection: keep-alive, X-Client-Secret\r\n"
        b"X-Client-Secret: 1\r\nKeep-Alive: timeout=5\r\nTE: trailers\r\n"
        b"Proxy-Authorization: Basic eA==\r\nUpgrade: h2c\r\nX-Other: kept\r\n\r\n"
    )
    async with proxied() as (gw, _, _), open_client(gw.port) as raw_client:
        response = await raw_client.request(raw)
    data = json.loads(response.body)
    names = {k.lower() for k, _ in data["headers"]}
    for name in (
        "connection",
        "x-client-secret",
        "keep-alive",
        "te",
        "proxy-authorization",
        "upgrade",
    ):
        assert name not in names
    assert seen(data, "x-other") == ["kept"]


async def test_hop_by_hop_response_fields_are_not_returned() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(
            b"HTTP/1.1 200 OK\r\nConnection: X-Upstream-Secret\r\n"
            b"X-Upstream-Secret: 1\r\nKeep-Alive: timeout=99\r\n"
            b"Proxy-Authenticate: Basic\r\nTrailer: X-Sum\r\nX-Kept: yes\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n"
        )
        await writer.drain()
        await reader.read()

    async with (
        RawUpstream(script) as up,
        running_gateway(upstream_toml("echo", up.port) + ROUTES) as gw,
        open_client(gw.port) as raw_client,
    ):
        response = await raw_client.request(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n")
    headers = response.head.headers
    for name in ("x-upstream-secret", "keep-alive", "proxy-authenticate", "trailer"):
        assert headers.get(name) is None
    assert headers.get("connection") is None
    assert headers.get("x-kept") == "yes"
    assert response.body == b"ok"


async def test_upstream_connections_are_reused() -> None:
    async with proxied() as (gw, http, port):
        for _ in range(5):
            await (await http.get(gw.url("/"))).read()
        pool = gw.state.pools[f"127.0.0.1:{port}"]
        assert pool.opened == 1
        assert pool.reused == 4


async def test_head_responses_keep_their_length() -> None:
    async def sized(request: Request) -> Response:
        return Response(b"0123456789")

    async with proxied(sized) as (gw, _, _), open_client(gw.port) as raw_client:
        head = await raw_client.request(b"HEAD / HTTP/1.1\r\nHost: h\r\n\r\n", "HEAD")
        get = await raw_client.request(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n")
    assert head.status == 200
    assert head.header("content-length") == "10"
    assert head.body == b""
    assert get.body == b"0123456789"


async def test_unmatched_and_malformed_requests() -> None:
    routes = '[[routes]]\nname = "api"\nupstream = "echo"\npath_prefix = "/api"\n'
    async with (
        running_gateway(upstream_toml("echo", 1) + routes) as gw,
        client() as http,
    ):
        missing = await http.get(gw.url("/other"))
        body = await missing.json()
        bad = await http.get(gw.url("/api/%2F"))
        await bad.read()
    assert missing.status == 404
    assert body["error"]["status"] == 404
    assert body["error"]["reason"] == "Not Found"
    assert body["error"]["request_id"] == missing.headers.get("x-request-id")
    assert missing.headers.get("content-type") == "application/json"
    assert bad.status == 400


async def test_metrics_count_proxied_requests() -> None:
    async with proxied() as (gw, http, _):
        await (await http.get(gw.url("/strip/x"))).read()
        await (await http.get(gw.url("/strip/y"))).read()
        text = gw.metrics.render()
    assert (
        'gateway_requests_total{route="strip",status_class="2xx",upstream="echo"} 2'
        in text
    )
    assert "gateway_active_requests 0" in text
    assert 'gateway_upstream_response_seconds_count{upstream="echo"} 2' in text


async def test_access_log_has_one_line_per_finished_request(
    caplog: pytest.LogCaptureFixture,
) -> None:
    toml = "access_log = true\n"
    async with (
        upstream_server(echo) as up,
        running_gateway(toml + upstream_toml("echo", up.port) + ROUTES) as gw,
        client() as http,
    ):
        with caplog.at_level(logging.INFO, logger="shardnet.gateway.access"):
            response = await http.get(
                gw.url("/strip/x?q=1"), headers={"X-Request-ID": "abc"}
            )
            await response.read()
            await (await http.get(gw.url("/a%2Fb"))).read()
    lines = [r.getMessage() for r in caplog.records if r.name.endswith(".access")]
    assert len(lines) == 2
    assert re.fullmatch(
        r'127\.0\.0\.1 "GET /strip/x\?q=1" 200 route=strip upstream=echo '
        r"\d+\.\dms id=abc",
        lines[0],
    )
    assert lines[1].startswith('127.0.0.1 "GET /a%2Fb" 400 route=- upstream=- ')


async def test_access_log_is_off_by_default(caplog: pytest.LogCaptureFixture) -> None:
    async with proxied() as (gw, http, _):
        with caplog.at_level(logging.INFO, logger="shardnet.gateway.access"):
            await (await http.get(gw.url("/strip/x"))).read()
    assert not [r for r in caplog.records if r.name.endswith(".access")]
