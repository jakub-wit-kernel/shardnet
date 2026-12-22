# SPDX-License-Identifier: Apache-2.0
"""The ``/metrics`` endpoint over real sockets, including bad clients."""

from __future__ import annotations

import asyncio
import io
from collections.abc import AsyncIterator

import pytest

from shardnet.runtime.metrics import Counter, Registry
from shardnet.runtime.metrics_http import MetricsServer

from .netutil import HOST, connect, eventually, read_until_eof


@pytest.fixture
async def registry() -> Registry:
    reg = Registry()
    Counter("scrapes_seen_total", "Test counter.", registry=reg).inc(3)
    return reg


@pytest.fixture
async def server(registry: Registry) -> AsyncIterator[MetricsServer]:
    srv = MetricsServer(registry, HOST, 0, read_timeout=0.3, max_request=1024)
    await srv.start()
    yield srv
    await srv.stop()


async def request(port: int, raw: bytes) -> tuple[int, dict[str, str], bytes]:
    reader, writer = await connect(port)
    try:
        writer.write(raw)
        data = await read_until_eof(reader)
    finally:
        writer.close()
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode().split("\r\n")
    status = int(lines[0].split(" ")[1])
    headers = {}
    for line in lines[1:]:
        name, _, value = line.partition(":")
        headers[name.strip().lower()] = value.strip()
    return status, headers, body


async def test_get_metrics(server: MetricsServer) -> None:
    status, headers, body = await request(
        server.port, b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"
    )
    assert status == 200
    assert headers["content-type"] == "text/plain; version=0.0.4; charset=utf-8"
    assert int(headers["content-length"]) == len(body)
    assert headers["connection"] == "close"
    assert b"scrapes_seen_total 3\n" in body


async def test_http_1_0_and_query_strings(server: MetricsServer) -> None:
    status, _, body = await request(server.port, b"GET /metrics?x=1 HTTP/1.0\r\n\r\n")
    assert status == 200
    assert b"scrapes_seen_total" in body


async def test_head_has_no_body(server: MetricsServer) -> None:
    status, headers, body = await request(
        server.port, b"HEAD /metrics HTTP/1.1\r\n\r\n"
    )
    assert status == 200
    assert int(headers["content-length"]) > 0
    assert body == b""


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (b"GET /other HTTP/1.1\r\n\r\n", 404),
        (b"POST /metrics HTTP/1.1\r\n\r\n", 405),
        (b"GET /metrics\r\n\r\n", 400),
        (b"GET /metrics SPDY/3\r\n\r\n", 400),
        (b"\xff\xfe /metrics HTTP/1.1\r\n\r\n", 400),
    ],
)
async def test_error_statuses(server: MetricsServer, raw: bytes, expected: int) -> None:
    status, headers, _ = await request(server.port, raw)
    assert status == expected
    if expected == 405:
        assert headers["allow"] == "GET, HEAD"


async def test_oversized_request_head(server: MetricsServer) -> None:
    raw = b"GET /metrics HTTP/1.1\r\nX-Big: " + b"a" * 4096 + b"\r\n\r\n"
    status, _, _ = await request(server.port, raw)
    assert status == 431


async def test_slow_client_times_out(server: MetricsServer) -> None:
    status, _, _ = await request(server.port, b"GET /metrics HTTP/1.1\r\n")
    assert status == 408


async def test_client_that_hangs_up_early(server: MetricsServer) -> None:
    reader, writer = await connect(server.port)
    writer.write(b"GET /met")
    writer.write_eof()
    assert await read_until_eof(reader) == b""
    writer.close()


async def test_refresh_runs_before_every_scrape(registry: Registry) -> None:
    calls: list[int] = []
    counter = Counter("refreshes_total", "x", registry=registry)

    async def refresh() -> None:
        calls.append(1)
        counter.inc()

    srv = MetricsServer(registry, HOST, 0, refresh=refresh)
    await srv.start()
    try:
        for n in (1, 2):
            _, _, body = await request(srv.port, b"GET /metrics HTTP/1.1\r\n\r\n")
            assert f"refreshes_total {n}\n".encode() in body
    finally:
        await srv.stop()


async def test_failing_refresh_is_a_500(registry: Registry) -> None:
    async def refresh() -> None:
        raise RuntimeError("workers unreachable")

    srv = MetricsServer(registry, HOST, 0, refresh=refresh)
    await srv.start()
    try:
        status, _, _ = await request(srv.port, b"GET /metrics HTTP/1.1\r\n\r\n")
        assert status == 500
    finally:
        await srv.stop()


async def test_concurrent_scrapers_are_capped(registry: Registry) -> None:
    srv = MetricsServer(registry, HOST, 0, max_clients=1, read_timeout=5)
    await srv.start()
    try:
        _, idle_writer = await connect(srv.port)
        await eventually(lambda: srv.active_clients == 1)
        status, _, _ = await request(srv.port, b"GET /metrics HTTP/1.1\r\n\r\n")
        assert status == 503
        idle_writer.close()
    finally:
        await srv.stop()


async def test_stop_cancels_slow_clients(registry: Registry) -> None:
    srv = MetricsServer(registry, HOST, 0, read_timeout=30)
    await srv.start()
    reader, writer = await connect(srv.port)
    await eventually(lambda: srv.active_clients == 1)
    await asyncio.wait_for(srv.stop(), 2)
    assert await read_until_eof(reader) == b""
    assert srv.port == -1
    writer.close()


async def test_health_endpoint(registry: Registry) -> None:
    healthy = True
    srv = MetricsServer(registry, HOST, 0, health=lambda: healthy)
    await srv.start()
    try:
        status, _, body = await request(srv.port, b"GET /healthz HTTP/1.1\r\n\r\n")
        assert (status, body) == (200, b"ok\n")
        healthy = False
        status, _, body = await request(srv.port, b"GET /healthz HTTP/1.1\r\n\r\n")
        assert (status, body) == (503, b"unhealthy\n")
        status, _, body = await request(srv.port, b"HEAD /healthz HTTP/1.1\r\n\r\n")
        assert (status, body) == (503, b"")
    finally:
        await srv.stop()


async def test_health_check_that_raises_is_unhealthy(
    registry: Registry, log_stream: io.StringIO
) -> None:
    def broken() -> bool:
        raise RuntimeError("cannot tell")

    srv = MetricsServer(registry, HOST, 0, health=broken)
    await srv.start()
    try:
        status, _, _ = await request(srv.port, b"GET /healthz HTTP/1.1\r\n\r\n")
        assert status == 503
        assert "cannot tell" in log_stream.getvalue()
    finally:
        await srv.stop()


async def test_no_health_endpoint_unless_asked(server: MetricsServer) -> None:
    status, _, _ = await request(server.port, b"GET /healthz HTTP/1.1\r\n\r\n")
    assert status == 404
