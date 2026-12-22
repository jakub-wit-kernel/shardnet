# SPDX-License-Identifier: Apache-2.0
"""Test helpers: a running server and a raw socket client that parses
responses with the package's own ResponseParser."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass

from shardnet.http.httpd import HttpServer, ServerConfig
from shardnet.http.message import Handler, Request, Response
from shardnet.http.parser import (
    ConnectionClosed,
    Data,
    EndOfMessage,
    Pending,
    ResponseHead,
    ResponseParser,
)

TIMEOUT = 5.0


@dataclass
class RawResponse:
    head: ResponseHead
    body: bytes
    interim: list[ResponseHead]

    @property
    def status(self) -> int:
        return self.head.status

    def header(self, name: str) -> str | None:
        return self.head.headers.get(name)


class RawClient:
    """A socket that writes raw bytes and reads parsed responses."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.parser = ResponseParser()
        self._fresh = True

    @classmethod
    async def connect(cls, port: int) -> RawClient:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        return cls(reader, writer)

    async def send(self, data: bytes) -> None:
        self.writer.write(data)
        await self.writer.drain()

    async def request(self, raw: bytes, method: str = "GET") -> RawResponse:
        await self.send(raw)
        return await self.response(method)

    async def response(self, method: str = "GET") -> RawResponse:
        """Read and parse the next response from the stream."""
        if not self._fresh:
            self.parser.start_next(method)
        else:
            self.parser.method = method
        self._fresh = False
        interim: list[ResponseHead] = []
        head: ResponseHead | None = None
        body = bytearray()
        while True:
            event = self.parser.next_event()
            if event is Pending.NEED_DATA:
                data = await asyncio.wait_for(self.reader.read(65536), TIMEOUT)
                if data:
                    self.parser.feed(data)
                else:
                    self.parser.feed_eof()
                continue
            if isinstance(event, ResponseHead):
                if event.informational and not self.parser.switched:
                    interim.append(event)
                else:
                    head = event
            elif isinstance(event, Data):
                body += event.data
            elif isinstance(event, EndOfMessage):
                assert head is not None
                return RawResponse(head, bytes(body), interim)
            elif isinstance(event, ConnectionClosed):
                raise ConnectionResetError("server closed before responding")
            else:
                assert head is not None, event
                return RawResponse(head, bytes(body), interim)

    async def read_eof(self) -> bytes:
        """Everything until the server closes; fails if it never does."""
        return await asyncio.wait_for(self.reader.read(), TIMEOUT)

    async def close(self) -> None:
        self.writer.close()
        with contextlib.suppress(ConnectionError):
            await self.writer.wait_closed()


@contextlib.asynccontextmanager
async def open_client(port: int) -> AsyncIterator[RawClient]:
    client = await RawClient.connect(port)
    try:
        yield client
    finally:
        await client.close()


async def echo_handler(request: Request) -> Response:
    """Echo method, path and body; the default handler for server tests."""
    body = await request.read()
    return Response(
        f"{request.method} {request.path} {len(body)}\n".encode() + body,
        headers=[("X-Requests", str(request.state.get("n", 0)))],
    )


@contextlib.asynccontextmanager
async def running_server(
    handler: Handler = echo_handler, config: ServerConfig | None = None
) -> AsyncIterator[HttpServer]:
    server = HttpServer(handler, "127.0.0.1", 0, config=config)
    await server.start()
    try:
        yield server
    finally:
        await server.stop(drain=1.0)


@contextlib.asynccontextmanager
async def serve(
    handler: Handler = echo_handler, config: ServerConfig | None = None
) -> AsyncIterator[tuple[HttpServer, RawClient]]:
    """A running server plus one connected raw client."""
    async with (
        running_server(handler, config) as server,
        open_client(server.port) as client,
    ):
        yield server, client


def get(path: str = "/", extra: bytes = b"") -> bytes:
    return b"GET " + path.encode() + b" HTTP/1.1\r\nHost: t\r\n" + extra + b"\r\n"


async def wait_for(predicate: Callable[[], bool], within: float = TIMEOUT) -> None:
    """Poll ``predicate()`` until true, failing after ``within`` seconds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within
    while not predicate():
        if loop.time() > deadline:
            raise TimeoutError("condition not met in time")
        await asyncio.sleep(0.01)
