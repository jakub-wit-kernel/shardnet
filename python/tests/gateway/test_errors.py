# SPDX-License-Identifier: Apache-2.0
"""Upstream failures mapped to 502, 503 and 504, and broken response bodies."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from shardnet.http.message import Request, Response

from ..http.helpers import open_client
from .helpers import (
    TIMEOUT,
    RawUpstream,
    client,
    closed_port,
    read_head,
    running_gateway,
    upstream_server,
    upstream_toml,
)

ROUTE = """
[[routes]]
name = "r"
upstream = "u"
retries = 0
connect_timeout = "100ms"
response_timeout = "200ms"
read_timeout = "200ms"
"""


async def get_error(toml: str) -> tuple[int, dict[str, Any]]:
    async with running_gateway(toml) as gw, client() as http:
        response = await http.get(gw.url("/x"))
        return response.status, await response.json()


async def test_refused_connection_is_502() -> None:
    status, body = await get_error(upstream_toml("u", closed_port()) + ROUTE)
    assert status == 502
    assert body["error"]["detail"] == "could not connect to upstream 'u'"


async def test_connect_timeout_is_504(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = asyncio.get_running_loop()
    original = loop.create_connection
    blackhole = closed_port()

    async def connect(factory: Any, host: str, port: int, **kwargs: Any) -> Any:
        if port == blackhole:
            await asyncio.Event().wait()
        return await original(factory, host, port, **kwargs)

    monkeypatch.setattr(loop, "create_connection", connect)
    status, body = await get_error(upstream_toml("u", blackhole) + ROUTE)
    assert status == 504
    assert body["error"]["detail"] == "timed out connecting to upstream 'u'"


async def test_slow_response_head_is_504() -> None:
    release = asyncio.Event()

    async def slow(request: Request) -> Response:
        await release.wait()
        return Response(b"late")

    async with upstream_server(slow) as up:
        status, body = await get_error(upstream_toml("u", up.port) + ROUTE)
        release.set()
    assert status == 504
    assert "did not answer within 0.2s" in body["error"]["detail"]


async def test_close_without_response_is_502() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)

    async with RawUpstream(script) as up:
        status, body = await get_error(upstream_toml("u", up.port) + ROUTE)
    assert status == 502
    assert body["error"]["detail"] == "upstream 'u' closed the connection"


async def test_invalid_response_is_502() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(b"HTTP/1.1 2000 Wrong\r\n\r\n")
        await reader.read()

    async with RawUpstream(script) as up:
        status, body = await get_error(upstream_toml("u", up.port) + ROUTE)
    assert status == 502
    assert body["error"]["detail"] == "upstream 'u' sent an invalid response"


async def test_no_available_endpoint_is_503() -> None:
    toml = upstream_toml("u", closed_port()) + ROUTE
    async with running_gateway(toml) as gw, client() as http:
        for ep in gw.state.upstreams["u"].endpoints:
            ep.healthy = False
        response = await http.get(gw.url("/"))
        body = await response.json()
    assert response.status == 503
    assert body["error"]["detail"] == "upstream 'u' has no available endpoint"


async def test_upstream_5xx_is_passed_through() -> None:
    async def failing(request: Request) -> Response:
        return Response(b"upstream says no", status=500)

    async with (
        upstream_server(failing) as up,
        running_gateway(upstream_toml("u", up.port) + ROUTE) as gw,
        client() as http,
    ):
        response = await http.get(gw.url("/"))
        assert response.status == 500
        assert await response.read() == b"upstream says no"


async def test_stalled_response_body_truncates_the_reply() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n"
        )
        await writer.drain()
        await reader.read()

    async with (
        RawUpstream(script) as up,
        running_gateway(upstream_toml("u", up.port) + ROUTE) as gw,
        open_client(gw.port) as raw,
    ):
        await raw.send(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n")
        data = await asyncio.wait_for(raw.reader.read(), TIMEOUT)
        pool = gw.state.pools[f"127.0.0.1:{up.port}"]
        assert pool.idle == 0
    assert b"200 OK" in data
    assert b"hello" in data
    assert not data.endswith(b"0\r\n\r\n")


async def test_truncated_response_body_closes_the_client_connection() -> None:
    async def script(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        await read_head(reader)
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial")
        await writer.drain()

    async with (
        RawUpstream(script) as up,
        running_gateway(upstream_toml("u", up.port) + ROUTE) as gw,
        open_client(gw.port) as raw,
    ):
        await raw.send(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n")
        data = await asyncio.wait_for(raw.reader.read(), TIMEOUT)
    head, _, body = data.partition(b"\r\n\r\n")
    assert b"Content-Length: 100" in head
    assert body == b"partial"


async def test_errors_are_counted_by_status_class() -> None:
    toml = upstream_toml("u", closed_port()) + ROUTE
    async with running_gateway(toml) as gw, client() as http:
        await (await http.get(gw.url("/"))).read()
        text = gw.metrics.render()
    assert 'gateway_requests_total{route="r",status_class="5xx",upstream="u"} 1' in text
