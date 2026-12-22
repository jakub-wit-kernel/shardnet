# SPDX-License-Identifier: Apache-2.0
"""Shared test helpers: real upstream servers and scripted raw upstreams."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import time
import tomllib
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass

from shardnet.gateway.config import parse_config
from shardnet.gateway.metrics import GatewayMetrics
from shardnet.gateway.proxy import Proxy, server_config
from shardnet.gateway.state import GatewayState
from shardnet.http.agent import ClientConfig, HttpClient
from shardnet.http.httpd import HttpServer, ServerConfig
from shardnet.http.message import Handler
from shardnet.http.parser import Limits

TIMEOUT = 5.0


@contextlib.asynccontextmanager
async def upstream_server(
    handler: Handler, config: ServerConfig | None = None
) -> AsyncIterator[HttpServer]:
    """A real shardnet.http server on 127.0.0.1 and a free port.

    ``max_pipelined`` is raised as in the gateway's own listeners: the
    server stalls bodies larger than it that arrive with their head.
    """
    default = ServerConfig(limits=Limits(max_body=None), max_pipelined=1 << 20)
    server = HttpServer(handler, "127.0.0.1", 0, config=config or default)
    await server.start()
    try:
        yield server
    finally:
        await server.stop(drain=1.0)


RawHandler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]


class RawUpstream:
    """A TCP server whose connections run a scripted coroutine."""

    def __init__(self, script: RawHandler) -> None:
        self._script = script
        self._server: asyncio.Server | None = None
        self.connections = 0
        self._tasks: set[asyncio.Task[None]] = set()

    async def _accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.connections += 1
        task = asyncio.current_task()
        if task is not None:
            self._tasks.add(task)
        try:
            await self._script(reader, writer)
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            if task is not None:
                self._tasks.discard(task)

    @property
    def port(self) -> int:
        assert self._server is not None
        port: int = self._server.sockets[0].getsockname()[1]
        return port

    async def __aenter__(self) -> RawUpstream:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        return self

    async def __aexit__(self, *exc: object) -> None:
        assert self._server is not None
        self._server.close()
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.wait(list(self._tasks), timeout=TIMEOUT)
        await self._server.wait_closed()


async def read_head(reader: asyncio.StreamReader) -> bytes:
    """Read one request head (through the blank line)."""
    return await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), TIMEOUT)


async def wait_for(predicate: Callable[[], bool], within: float = TIMEOUT) -> None:
    """Poll ``predicate()`` until true, failing after ``within`` seconds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within
    while not predicate():
        if loop.time() > deadline:
            raise TimeoutError("condition not met in time")
        await asyncio.sleep(0.005)


def closed_port() -> int:
    """A port with nothing listening on it (connections are refused)."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port


@dataclass
class RunningGateway:
    """A gateway serving one config on 127.0.0.1."""

    server: HttpServer
    state: GatewayState
    metrics: GatewayMetrics

    @property
    def port(self) -> int:
        return self.server.port

    def url(self, path: str = "/") -> str:
        return f"http://127.0.0.1:{self.port}{path}"


@contextlib.asynccontextmanager
async def running_gateway(
    toml: str, clock: Callable[[], float] = time.monotonic
) -> AsyncIterator[RunningGateway]:
    """Run a Proxy for the config ``toml`` behind a shardnet.http server."""
    metrics = GatewayMetrics()
    state = GatewayState(
        parse_config(tomllib.loads(toml)), clock=clock, on_eject=metrics.ejected
    )
    proxy = Proxy(lambda: state, metrics=metrics, clock=clock)
    server = HttpServer(
        proxy, "127.0.0.1", 0, config=server_config(state.config.listeners[0])
    )
    await server.start()
    try:
        yield RunningGateway(server, state, metrics)
    finally:
        await server.stop(drain=1.0)
        for pool in state.pools.values():
            pool.retire()


def upstream_toml(name: str, *ports: int, extra: str = "") -> str:
    """An [[upstreams]] table with endpoints on 127.0.0.1."""
    endpoints = ", ".join(f'{{ address = "127.0.0.1:{p}" }}' for p in ports)
    return f'[[upstreams]]\nname = "{name}"\nendpoints = [{endpoints}]\n{extra}\n'


def client() -> HttpClient:
    """An HTTP client for talking to the gateway in tests."""
    return HttpClient(
        ClientConfig(decompress=False, read_timeout=TIMEOUT, max_redirects=0)
    )


class FakeClock:
    """A monotonic clock that only moves when told to."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds
