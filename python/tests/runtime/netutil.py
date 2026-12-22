# SPDX-License-Identifier: Apache-2.0
"""Client-side helpers for tests against real sockets."""

from __future__ import annotations

import asyncio
import socket
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any, cast

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection
from shardnet.runtime.handler import Handler
from shardnet.runtime.worker import Worker

from .fakes import RecordingHandler

HOST = "127.0.0.1"


async def eventually(
    predicate: Callable[[], bool], within: float = 5.0, what: str = "condition"
) -> None:
    """Poll ``predicate`` until it holds, failing after ``within`` seconds."""
    deadline = time.monotonic() + within
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.005)


@asynccontextmanager
async def running_worker(handler: Handler, **cfg: Any) -> AsyncIterator[Worker]:
    """A started worker on 127.0.0.1, stopped on exit."""
    cfg.setdefault("host", HOST)
    worker = Worker(0, handler, RuntimeConfig(**cfg))
    await worker.start()
    try:
        yield worker
    finally:
        await worker.stop(cfg.get("drain", 1.0))


class UdpClient(asyncio.DatagramProtocol):
    """A connected UDP client that queues whatever it receives."""

    def __init__(self) -> None:
        self.received: asyncio.Queue[bytes] = asyncio.Queue()
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = cast(asyncio.DatagramTransport, transport)

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.received.put_nowait(data)

    def send(self, data: bytes) -> None:
        assert self.transport is not None
        self.transport.sendto(data)

    async def recv(self, within: float = 5.0) -> bytes:
        return await asyncio.wait_for(self.received.get(), within)

    def close(self) -> None:
        if self.transport is not None:
            self.transport.close()


async def udp_client(port: int) -> UdpClient:
    loop = asyncio.get_running_loop()
    _, client = await loop.create_datagram_endpoint(UdpClient, remote_addr=(HOST, port))
    return client


async def connect(
    port: int, *, rcvbuf: int | None = None
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Connect to the server; ``rcvbuf`` shrinks the receive window."""
    if rcvbuf is None:
        return await asyncio.open_connection(HOST, port)
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        # Set before connecting: it fixes the advertised window and turns
        # off autotuning, so a client that stops reading fills up fast.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        sock.setblocking(False)
        await asyncio.get_running_loop().sock_connect(sock, (HOST, port))
    except BaseException:
        sock.close()
        raise
    return await asyncio.open_connection(sock=sock)


class SmallSendBuffer(RecordingHandler):
    """Echo handler that shrinks each socket's kernel send buffer.

    Loopback otherwise absorbs megabytes before asyncio has to queue any
    output, which makes backpressure slow and costly to provoke.
    """

    def on_open(self, conn: Connection) -> None:
        super().on_open(conn)
        sock = conn.get_extra_info("socket")
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)


async def echo_once(port: int, payload: bytes) -> bytes:
    reader, writer = await connect(port)
    try:
        writer.write(payload)
        await writer.drain()
        return await asyncio.wait_for(reader.readexactly(len(payload)), 5)
    finally:
        writer.close()
        await writer.wait_closed()


async def read_until_eof(reader: asyncio.StreamReader, within: float = 5.0) -> bytes:
    return await asyncio.wait_for(reader.read(), within)
