# SPDX-License-Identifier: Apache-2.0
"""Socket helpers for end-to-end tests: a running server and a raw client."""

from __future__ import annotations

import asyncio
import tempfile
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from typing import Any

from shardnet.kv.config import KVConfig
from shardnet.kv.engine import Engine
from shardnet.kv.parser import NEED_MORE, RespParser
from shardnet.kv.resp import encode_command
from shardnet.kv.server import KVServer

TIMEOUT = 5.0


async def eventually(predicate: Callable[[], bool]) -> None:
    """Poll ``predicate`` until it holds, failing after ``TIMEOUT`` seconds."""
    for _ in range(int(TIMEOUT / 0.005)):
        if predicate():
            return
        await asyncio.sleep(0.005)
    raise AssertionError("condition not met in time")


class RawClient:
    """Bytes in, parsed replies out; no conveniences, so tests see the wire."""

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.parser = RespParser()

    async def send(self, *args: Any) -> None:
        self.writer.write(encode_command(*args))
        await self.writer.drain()

    async def send_raw(self, data: bytes) -> None:
        self.writer.write(data)
        await self.writer.drain()

    async def read(self) -> Any:
        while True:
            value = self.parser.gets()
            if value is not NEED_MORE:
                return value
            data = await asyncio.wait_for(self.reader.read(65536), TIMEOUT)
            if not data:
                raise ConnectionError("server closed the connection")
            self.parser.feed(data)

    async def call(self, *args: Any) -> Any:
        await self.send(*args)
        return await self.read()

    async def closed_by_server(self) -> bool:
        """True once the server has closed the connection (EOF)."""
        try:
            while True:
                data = await asyncio.wait_for(self.reader.read(65536), TIMEOUT)
                if not data:
                    return True
                self.parser.feed(data)
        except ConnectionResetError:
            return True

    async def close(self) -> None:
        self.writer.close()
        with suppress(ConnectionError):
            await self.writer.wait_closed()


@asynccontextmanager
async def running_server(
    config: KVConfig | None = None, engine: Engine | None = None
) -> AsyncIterator[KVServer]:
    with tempfile.TemporaryDirectory() as tmp:
        cfg = config or KVConfig(host="127.0.0.1", port=0)
        if cfg.dir == ".":
            # Never read or write data files in the working directory.
            cfg.dir = tmp
        server = KVServer(cfg, engine)
        await server.start()
        try:
            yield server
        finally:
            await server.stop(drain=1.0)


@asynccontextmanager
async def raw_client(server: KVServer) -> AsyncIterator[RawClient]:
    reader, writer = await asyncio.open_connection("127.0.0.1", server.port)
    client = RawClient(reader, writer)
    try:
        yield client
    finally:
        await client.close()
