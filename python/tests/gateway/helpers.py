# SPDX-License-Identifier: Apache-2.0
"""Shared test helpers: real upstream servers and scripted raw upstreams."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable

from shardnet.http.httpd import HttpServer, ServerConfig
from shardnet.http.message import Handler
from shardnet.http.parser import Limits

TIMEOUT = 5.0


@contextlib.asynccontextmanager
async def upstream_server(
    handler: Handler, config: ServerConfig | None = None
) -> AsyncIterator[HttpServer]:
    """A real shardnet.http server on 127.0.0.1 and a free port."""
    server = HttpServer(
        handler,
        "127.0.0.1",
        0,
        config=config or ServerConfig(limits=Limits(max_body=None)),
    )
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
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port: int = sock.getsockname()[1]
    return port
