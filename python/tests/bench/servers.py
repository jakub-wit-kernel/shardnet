# SPDX-License-Identifier: Apache-2.0
"""Small in-process servers the bench tests drive.

Each server is an async context manager on 127.0.0.1 port 0. Handlers are
tracked so leaving the context cancels them and closes every client
socket, including handlers that deliberately never answer.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Awaitable, Callable

Handler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]


class Server:
    def __init__(self, handler: Handler) -> None:
        self._handler = handler
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()
        self._writers: set[asyncio.StreamWriter] = set()
        # Every accepted transport, from connection_made to connection_lost.
        self._transports: set[asyncio.BaseTransport] = set()
        self._made = 0  # protocols created, i.e. connections accepted
        self.port = 0
        self.accepted = 0
        self.accept_times: list[float] = []

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)  # type: ignore[arg-type]
        self._writers.add(writer)
        self.accepted += 1
        self.accept_times.append(time.monotonic())
        try:
            await self._handler(reader, writer)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self._writers.discard(writer)
            writer.transport.abort()

    async def __aenter__(self) -> Server:
        loop = asyncio.get_running_loop()
        self._server = await loop.create_server(self._protocol, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    def _protocol(self) -> asyncio.StreamReaderProtocol:
        self._made += 1
        return _TrackedProtocol(self)

    async def __aexit__(self, *exc: object) -> None:
        assert self._server is not None
        # A client connect cancelled at the end of a run can still be in the
        # kernel's accept queue. If the listener accepts it in the same loop
        # turn as close(), asyncio's _accept_connection2 then fails
        # server._attach() and drops the socket unclosed. So let pending
        # accepts settle first (the load generator has stopped, nothing new
        # is coming), and only then close the listener.
        await self._settle()
        self._server.close()
        await self._settle()
        await self._server.wait_closed()

    async def _settle(self) -> None:
        """Abort every connection until a few loop turns pass quietly."""
        deadline = time.monotonic() + 2.0
        quiet = 0
        while quiet < 5 and time.monotonic() < deadline:
            made = self._made
            busy = bool(self._transports or self._tasks)
            for transport in list(self._transports):
                transport.abort()  # type: ignore[attr-defined]
            for task in list(self._tasks):
                task.cancel()
            for task in list(self._tasks):
                with contextlib.suppress(asyncio.CancelledError):
                    await task
                self._tasks.discard(task)
            await asyncio.sleep(0)
            quiet = 0 if busy or self._made != made else quiet + 1


class _TrackedProtocol(asyncio.StreamReaderProtocol):
    """Stream protocol that records its transport on the owning Server."""

    def __init__(self, server: Server) -> None:
        loop = asyncio.get_running_loop()
        super().__init__(asyncio.StreamReader(loop=loop), server._serve, loop=loop)
        self._owner = server
        self._tracked: asyncio.BaseTransport | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._tracked = transport
        self._owner._transports.add(transport)
        super().connection_made(transport)

    def connection_lost(self, exc: Exception | None) -> None:
        if self._tracked is not None:
            self._owner._transports.discard(self._tracked)
        super().connection_lost(exc)


async def echo(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    while data := await reader.read(65536):
        writer.write(data)
        await writer.drain()


def echo_then_close(limit: int) -> Handler:
    """Echo ``limit`` bytes, then hang up in the middle of a request."""

    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        left = limit
        while left > 0 and (data := await reader.read(min(left, 65536))):
            writer.write(data)
            left -= len(data)
        await writer.drain()

    return handler


async def silent(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Read and never answer: every request times out."""
    while await reader.read(65536):
        pass


def reply_with(data: bytes) -> Handler:
    """Answer the first read with fixed bytes, then keep reading."""

    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if await reader.read(65536):
            writer.write(data)
            await writer.drain()
        while await reader.read(65536):
            pass

    return handler


def http_responder(
    status: int = 200, body: bytes = b"ok", *, close_every: int = 0
) -> Handler:
    """Answer each request; ``close_every`` adds Connection: close."""

    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        served = 0
        while True:
            head = await reader.readuntil(b"\r\n\r\n")
            length = 0
            for line in head.split(b"\r\n"):
                name, _, value = line.partition(b":")
                if name.strip().lower() == b"content-length":
                    length = int(value)
            if length:
                await reader.readexactly(length)
            served += 1
            closing = close_every and served % close_every == 0
            extra = b"Connection: close\r\n" if closing else b""
            writer.write(
                b"HTTP/1.1 %d X\r\nContent-Length: %d\r\n%s\r\n%s"
                % (status, len(body), extra, body)
            )
            await writer.drain()
            if closing:
                return

    return handler


async def read_resp_command(reader: asyncio.StreamReader) -> list[bytes]:
    header = await reader.readuntil(b"\r\n")
    assert header.startswith(b"*")
    args = []
    for _ in range(int(header[1:-2])):
        size_line = await reader.readuntil(b"\r\n")
        assert size_line.startswith(b"$")
        args.append((await reader.readexactly(int(size_line[1:-2]) + 2))[:-2])
    return args


async def resp_store(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    """A tiny PING/GET/SET server; unknown commands get an error reply."""
    data: dict[bytes, bytes] = {}
    while True:
        args = await read_resp_command(reader)
        cmd = args[0].upper()
        if cmd == b"PING":
            writer.write(b"+PONG\r\n")
        elif cmd == b"SET":
            data[args[1]] = args[2]
            writer.write(b"+OK\r\n")
        elif cmd == b"GET":
            value = data.get(args[1])
            if value is None:
                writer.write(b"$-1\r\n")
            else:
                writer.write(b"$%d\r\n%s\r\n" % (len(value), value))
        else:
            writer.write(b"-ERR unknown command\r\n")
        await writer.drain()


def line_server(reply: Callable[[bytes], bytes]) -> Handler:
    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        while line := await reader.readline():
            writer.write(reply(line.rstrip(b"\r\n")) + b"\n")
            await writer.drain()

    return handler


def delayed_echo(delay: float) -> Handler:
    """Echo each chunk after ``delay`` seconds: a slow server."""

    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        while data := await reader.read(65536):
            await asyncio.sleep(delay)
            writer.write(data)
            await writer.drain()

    return handler


class UdpEcho(asyncio.DatagramProtocol):
    """Echo datagrams, dropping every ``drop_every``-th one (0: none)."""

    def __init__(self, drop_every: int = 0, *, reply: bool = True) -> None:
        self.drop_every = drop_every
        self.reply = reply
        self.received = 0
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.received += 1
        if not self.reply or (self.drop_every and self.received % self.drop_every == 0):
            return
        assert self.transport is not None
        self.transport.sendto(data, addr)


class UdpServer:
    def __init__(self, proto: UdpEcho) -> None:
        self.proto = proto
        self.port = 0

    async def __aenter__(self) -> UdpServer:
        loop = asyncio.get_running_loop()
        transport, _ = await loop.create_datagram_endpoint(
            lambda: self.proto, local_addr=("127.0.0.1", 0)
        )
        self.port = transport.get_extra_info("sockname")[1]
        return self

    async def __aexit__(self, *exc: object) -> None:
        assert self.proto.transport is not None
        self.proto.transport.close()


async def resp_errors(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    """Answer every command with an error reply."""
    while True:
        await read_resp_command(reader)
        writer.write(b"-ERR read only replica\r\n")
        await writer.drain()


async def http_truncated(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    """Answer once, then promise 100 bytes of body, send 10 and hang up."""
    await reader.readuntil(b"\r\n\r\n")
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n0123456789")
    await writer.drain()


def reply_and_close(data: bytes) -> Handler:
    """Answer the first read with ``data`` and hang up."""

    async def handler(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if await reader.read(65536):
            writer.write(data)
            await writer.drain()

    return handler
