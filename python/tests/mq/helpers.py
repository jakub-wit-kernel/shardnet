# SPDX-License-Identifier: Apache-2.0
"""Helpers shared by the mq tests."""

from __future__ import annotations

import asyncio
import contextlib
import signal
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path

from shardnet.mq import messages as m
from shardnet.mq.codec import Frame, FrameDecoder, encode_frame
from shardnet.mq.schema import Struct


class FakeClock:
    """A millisecond clock that only moves when a test says so."""

    def __init__(self, now: int = 1_000_000) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


async def wait_for(
    predicate: Callable[[], bool], within: float = 5.0, interval: float = 0.005
) -> None:
    """Poll ``predicate`` until it holds, failing after ``within`` seconds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError("condition not reached before the deadline")
        await asyncio.sleep(interval)


async def wait_for_async(
    check: Callable[[], Awaitable[bool]], within: float = 10.0, interval: float = 0.05
) -> None:
    """Like :func:`wait_for`, for checks that need to await (a request)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within
    while not await check():
        if loop.time() > deadline:
            raise AssertionError("condition not reached before the deadline")
        await asyncio.sleep(interval)


class RawConnection:
    """A bare framed connection, for poking the broker with exact bytes."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self.decoder = FrameDecoder()
        self.pending: list[Frame] = []
        self.next_id = 1

    @classmethod
    async def open(cls, port: int) -> RawConnection:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        return cls(reader, writer)

    def send(self, key: m.ApiKey, body: Struct, version: int = 0) -> int:
        rid = self.next_id
        self.next_id += 1
        self.writer.write(encode_frame(m.encode_request(key, version, rid, body)))
        return rid

    async def receive(self) -> Frame:
        async with asyncio.timeout(5):
            while not self.pending:
                self.pending += self.decoder.feed(await self.reader.read(65536))
                if not self.pending and self.reader.at_eof():
                    raise ConnectionError("closed by the broker")
        return self.pending.pop(0)

    async def call(self, key: m.ApiKey, body: Struct, version: int = 0) -> Struct:
        rid = self.send(key, body, version)
        frame = await self.receive()
        assert frame.request_id == rid
        return m.decode_response(frame, m.APIS[key], version)

    async def closed_by_peer(self) -> bool:
        """Wait for the broker to close the connection, then close our end."""
        async with asyncio.timeout(5):
            while await self.reader.read(65536):
                pass
        await self.close()
        return True

    async def close(self) -> None:
        self.writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await self.writer.wait_closed()


class Server:
    """A ``shardnet mq serve`` subprocess."""

    def __init__(self, proc: asyncio.subprocess.Process, port: int) -> None:
        self.proc = proc
        self.port = port
        self.bootstrap = f"127.0.0.1:{port}"

    async def terminate(self) -> int:
        if self.proc.returncode is None:
            self.proc.send_signal(signal.SIGTERM)
        async with asyncio.timeout(10):
            return await self.proc.wait()


async def start_server(data: Path, *extra: str) -> Server:
    """Run ``serve`` on port 0 and wait for its ``listening`` line."""
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "shardnet",
        "mq",
        "--log-level",
        "warn",
        "serve",
        "--port",
        "0",
        "--data",
        str(data),
        *extra,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert proc.stdout is not None
    async with asyncio.timeout(10):
        line = (await proc.stdout.readline()).decode().strip()
    assert line.startswith("listening mq="), line
    return Server(proc, int(line.split("=", 1)[1]))
