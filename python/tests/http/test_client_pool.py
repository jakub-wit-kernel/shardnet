# SPDX-License-Identifier: Apache-2.0
"""Connection pooling, reuse and retry in the HTTP client."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from shardnet.http.agent import ClientConfig, HttpClient
from shardnet.http.httpd import HttpServer, ServerConfig
from shardnet.http.message import Request, Response

from .helpers import running_server, wait_for


async def peer_port(request: Request) -> Response:
    """Answer with the client's source port, which identifies a connection."""
    assert request.client is not None
    return Response(str(request.client[1]))


@pytest.fixture
async def server() -> AsyncIterator[HttpServer]:
    async with running_server(peer_port) as srv:
        yield srv


def url(server: HttpServer, path: str = "/") -> str:
    return f"http://127.0.0.1:{server.port}{path}"


async def test_sequential_requests_reuse_one_connection(server: HttpServer) -> None:
    async with HttpClient() as client:
        ports = {await (await client.get(url(server))).text() for _ in range(5)}
        assert len(ports) == 1
        assert client.idle_connections(url(server)) == 1
        assert len(server.connections) == 1


async def test_abandoned_body_is_not_reused(server: HttpServer) -> None:
    async with HttpClient() as client:
        first = await client.get(url(server))
        first.close()  # body never read: the connection cannot be reused
        assert client.idle_connections(url(server)) == 0
        second = await (await client.get(url(server))).text()
        assert second != ""
        await wait_for(lambda: len(server.connections) == 1)


async def test_concurrency_is_bounded_per_origin() -> None:
    release = asyncio.Event()
    active = 0
    peak = 0

    async def handler(request: Request) -> Response:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await release.wait()
        active -= 1
        return Response(b"ok")

    async with (
        running_server(handler) as srv,
        HttpClient(ClientConfig(max_per_origin=2)) as client,
    ):

        async def fetch() -> bytes:
            return await (await client.get(url(srv))).read()

        tasks = [asyncio.create_task(fetch()) for _ in range(5)]
        await wait_for(lambda: active == 2)
        release.set()
        assert await asyncio.gather(*tasks) == [b"ok"] * 5
        assert peak == 2
        assert client.idle_connections(url(srv)) == 2


async def test_expired_idle_connections_are_replaced(server: HttpServer) -> None:
    async with HttpClient(ClientConfig(idle_timeout=0.0)) as client:
        first = await (await client.get(url(server))).text()
        second = await (await client.get(url(server))).text()
        assert first != second


async def test_server_closed_idle_connection_is_detected() -> None:
    config = ServerConfig(idle_timeout=0.1)
    async with running_server(peer_port, config) as srv, HttpClient() as client:
        first = await (await client.get(url(srv))).text()
        await wait_for(lambda: not srv.connections)
        second = await (await client.get(url(srv))).text()
        assert first != second


async def test_connection_close_response_is_not_pooled(server: HttpServer) -> None:
    async with HttpClient() as client:
        r = await client.get(url(server), headers={"Connection": "close"})
        await r.read()
        assert client.idle_connections(url(server)) == 0


class FlakyServer:
    """Answers the first request on its first connection, then drops that
    connection when the second request arrives, as a server whose idle
    timer fires at the wrong moment would."""

    def __init__(self) -> None:
        self.connections = 0
        self.answered = False
        self.server: asyncio.Server | None = None

    async def handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.connections += 1
        number = self.connections
        try:
            while await reader.readuntil(b"\r\n\r\n"):
                if number == 1 and self.answered:
                    break
                self.answered = True
                body = f"conn{number}".encode()
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s"
                    % (len(body), body)
                )
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    async def __aenter__(self) -> int:
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        return int(self.server.sockets[0].getsockname()[1])

    async def __aexit__(self, *exc: object) -> None:
        assert self.server is not None
        self.server.close()
        await self.server.wait_closed()


async def test_idempotent_request_is_retried_on_a_fresh_connection() -> None:
    flaky = FlakyServer()
    async with flaky as port, HttpClient() as client:
        base = f"http://127.0.0.1:{port}/"
        assert await (await client.get(base)).text() == "conn1"
        assert await (await client.get(base)).text() == "conn2"
        assert flaky.connections == 2


async def test_non_idempotent_request_is_not_retried() -> None:
    flaky = FlakyServer()
    async with flaky as port, HttpClient() as client:
        base = f"http://127.0.0.1:{port}/"
        assert await (await client.get(base)).text() == "conn1"
        with pytest.raises(ConnectionError):
            await client.post(base, body=b"x")


async def test_close_drops_idle_connections(server: HttpServer) -> None:
    client = HttpClient()
    await (await client.get(url(server))).read()
    await client.close()
    assert client.idle_connections(url(server)) == 0
    await wait_for(lambda: not server.connections)
