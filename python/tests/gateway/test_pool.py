# SPDX-License-Identifier: Apache-2.0
"""Keep-alive pools: reuse, limits, expiry and retirement."""

from __future__ import annotations

import asyncio

import pytest

from shardnet.gateway.pool import ConnectionPool
from shardnet.gateway.upstream import ConnectError, UpstreamConnection
from shardnet.http.message import Request, Response

from .helpers import TIMEOUT, closed_port, upstream_server


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


async def ok(request: Request) -> Response:
    return Response(b"ok")


async def roundtrip(conn: UpstreamConnection) -> bool:
    conn.begin("GET")
    conn.write(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
    await asyncio.wait_for(conn.response_head(), TIMEOUT)
    await conn.body.read_all()
    return conn.finish()


async def test_released_connections_are_reused() -> None:
    async with upstream_server(ok) as server:
        pool = ConnectionPool("127.0.0.1", server.port)
        conn, reused = await pool.acquire(TIMEOUT)
        assert not reused
        pool.release(conn, await roundtrip(conn))
        again, reused = await pool.acquire(TIMEOUT)
        assert reused
        assert again is conn
        pool.release(again, await roundtrip(again))
        assert pool.status() == {"idle": 1, "active": 0, "opened": 1, "reused": 1}
        pool.retire()


async def test_most_recent_connection_is_used_first() -> None:
    async with upstream_server(ok) as server:
        pool = ConnectionPool("127.0.0.1", server.port)
        first, _ = await pool.acquire(TIMEOUT)
        second, _ = await pool.acquire(TIMEOUT)
        pool.release(first, await roundtrip(first))
        pool.release(second, await roundtrip(second))
        assert (await pool.acquire(TIMEOUT))[0] is second
        pool.retire()
        first.close()
        second.close()


async def test_non_reusable_connections_are_closed() -> None:
    async with upstream_server(ok) as server:
        pool = ConnectionPool("127.0.0.1", server.port)
        conn, _ = await pool.acquire(TIMEOUT)
        pool.release(conn, False)
        await asyncio.wait_for(conn.closed, TIMEOUT)
        assert pool.idle == 0


async def test_idle_connections_are_capped() -> None:
    async with upstream_server(ok) as server:
        pool = ConnectionPool("127.0.0.1", server.port, max_idle=2)
        conns = [(await pool.acquire(TIMEOUT))[0] for _ in range(3)]
        for conn in conns:
            pool.release(conn, await roundtrip(conn))
        assert pool.idle == 2
        await asyncio.wait_for(conns[0].closed, TIMEOUT)
        pool.retire()


async def test_expired_and_dead_connections_are_skipped() -> None:
    clock = FakeClock()
    async with upstream_server(ok) as server:
        pool = ConnectionPool("127.0.0.1", server.port, idle_timeout=10.0, clock=clock)
        stale, _ = await pool.acquire(TIMEOUT)
        pool.release(stale, await roundtrip(stale))
        clock.now = 11.0
        fresh, reused = await pool.acquire(TIMEOUT)
        assert not reused
        assert fresh is not stale
        await asyncio.wait_for(stale.closed, TIMEOUT)
        pool.release(fresh, await roundtrip(fresh))
        fresh.close()
        await asyncio.wait_for(fresh.closed, TIMEOUT)
        third, reused = await pool.acquire(TIMEOUT)
        assert not reused
        pool.release(third, False)


async def test_sweep_closes_expired_idle_connections() -> None:
    clock = FakeClock()
    async with upstream_server(ok) as server:
        pool = ConnectionPool("127.0.0.1", server.port, idle_timeout=5.0, clock=clock)
        a, _ = await pool.acquire(TIMEOUT)
        b, _ = await pool.acquire(TIMEOUT)
        pool.release(a, await roundtrip(a))
        clock.now = 4.0
        pool.release(b, await roundtrip(b))
        clock.now = 6.0
        assert pool.sweep() == 1
        assert pool.idle == 1
        await asyncio.wait_for(a.closed, TIMEOUT)
        pool.retire()


async def test_retired_pool_closes_connections_when_released() -> None:
    async with upstream_server(ok) as server:
        pool = ConnectionPool("127.0.0.1", server.port)
        idle, _ = await pool.acquire(TIMEOUT)
        busy, _ = await pool.acquire(TIMEOUT)
        pool.release(idle, await roundtrip(idle))
        pool.retire()
        await asyncio.wait_for(idle.closed, TIMEOUT)
        pool.release(busy, await roundtrip(busy))
        await asyncio.wait_for(busy.closed, TIMEOUT)
        assert pool.idle == 0


async def test_discarded_connections_are_aborted() -> None:
    async with upstream_server(ok) as server:
        pool = ConnectionPool("127.0.0.1", server.port)
        conn, _ = await pool.acquire(TIMEOUT)
        pool.discard(conn)
        await asyncio.wait_for(conn.closed, TIMEOUT)
        assert pool.active == 0


async def test_connect_failures_propagate() -> None:
    pool = ConnectionPool("127.0.0.1", closed_port())
    with pytest.raises(ConnectError):
        await pool.acquire(TIMEOUT)
    assert pool.active == 0
