# SPDX-License-Identifier: Apache-2.0
"""An asyncio client for the kv server (and any Redis-protocol server).

One :class:`KVClient` is one connection. Commands are written as soon as
they are issued and their reply futures queued in order; a background
task parses replies and resolves the oldest future. Concurrent callers
are therefore pipelined for free, and :class:`Pipeline` batches a known
list of commands into a single write.

The FIFO of futures is the whole protocol state, so anything that could
desynchronize it closes the connection instead: a command timeout, a
malformed reply, the peer going away. A caller that gives up waiting
(cancellation) is different: its future is cancelled, its reply is
still read and dropped, and the order stays intact.

Out-of-band frames (RESP3 pushes) never consume a future; they go to
the ``on_push`` callback, which the reader awaits.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from typing import Any, Final

from shardnet.common.errors import ProtocolError

from .parser import RespParser
from .resp import Push, ReplyError, encode_command

__all__ = ["KVClient", "Pipeline"]

_READ_SIZE: Final = 64 * 1024


class KVClient:
    """A connection to a kv server; see :meth:`connect`."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        command_timeout: float | None = None,
        on_push: Callable[[Any], Awaitable[None]] | None = None,
        is_push: Callable[[Any], bool] | None = None,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self.command_timeout = command_timeout
        self._on_push = on_push
        self._is_push = is_push or (lambda value: isinstance(value, Push))
        self._parser = RespParser()
        self._waiting: deque[asyncio.Future[Any]] = deque()
        self._error: BaseException | None = None
        self._params: dict[str, Any] = {}
        self._read_task = asyncio.get_running_loop().create_task(self._read_loop())

    @classmethod
    async def connect(
        cls,
        host: str = "127.0.0.1",
        port: int = 6379,
        *,
        password: str | None = None,
        db: int = 0,
        protocol: int = 2,
        name: str | None = None,
        connect_timeout: float = 10.0,
        command_timeout: float | None = None,
        **kwargs: Any,
    ) -> KVClient:
        """Connect, authenticate and select ``db``.

        ``protocol=3`` switches to RESP3 with HELLO, so replies carry maps,
        sets and doubles and pushes arrive out of band.
        """
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), connect_timeout
        )
        client = cls(reader, writer, command_timeout=command_timeout, **kwargs)
        client._params = {
            "host": host,
            "port": port,
            "password": password,
            "db": db,
            "protocol": protocol,
            "name": name,
            "connect_timeout": connect_timeout,
            "command_timeout": command_timeout,
        }
        try:
            await client._handshake(password, db, protocol, name)
        except BaseException:
            await client.close()
            raise
        return client

    async def _handshake(
        self, password: str | None, db: int, protocol: int, name: str | None
    ) -> None:
        setup: list[list[Any]] = []
        if protocol != 2:
            hello: list[Any] = ["HELLO", protocol]
            if password is not None:
                hello += ["AUTH", "default", password]
            setup.append(hello)
        elif password is not None:
            setup.append(["AUTH", password])
        if name:
            setup.append(["CLIENT", "SETNAME", name])
        if db:
            setup.append(["SELECT", db])
        if setup:
            await self.execute_many(setup, raise_on_error=True)

    # -- reading ------------------------------------------------------------

    async def _read_loop(self) -> None:
        try:
            while True:
                data = await self._reader.read(_READ_SIZE)
                if not data:
                    raise ConnectionError("connection closed by the server")
                self._parser.feed(data)
                for value in self._parser:
                    if not self._is_push(value):
                        self._resolve(value)
                    elif self._on_push is not None:
                        # Awaited: a slow consumer stops this loop reading,
                        # which is the backpressure we want.
                        await self._on_push(value)
        except (OSError, ProtocolError) as e:
            self._fail(e)
        except asyncio.CancelledError:
            self._fail(ConnectionError("connection closed"))
            raise

    def _resolve(self, reply: Any) -> None:
        if not self._waiting:
            raise ProtocolError("reply received with no command pending")
        fut = self._waiting.popleft()
        if not fut.done():  # Cancelled callers' replies are dropped.
            fut.set_result(reply)

    def _fail(self, error: BaseException) -> None:
        if self._error is None:
            self._error = error
        while self._waiting:
            fut = self._waiting.popleft()
            if not fut.done():
                fut.set_exception(_copy_error(self._error))
        self._writer.close()

    # -- writing ------------------------------------------------------------

    @property
    def closed(self) -> bool:
        return self._error is not None

    def send(
        self, commands: Sequence[Sequence[Any]], *, expect: bool = True
    ) -> list[asyncio.Future[Any]]:
        """Write ``commands`` at once and return one reply future each.

        ``expect=False`` writes commands whose replies arrive as pushes
        (SUBSCRIBE and friends in RESP2), so no future is queued.
        """
        if self._error is not None:
            raise _copy_error(self._error)
        self._writer.write(b"".join(encode_command(*argv) for argv in commands))
        if not expect:
            return []
        loop = asyncio.get_running_loop()
        futures = [loop.create_future() for _ in commands]
        self._waiting.extend(futures)
        return futures

    async def _wait(self, futures: list[asyncio.Future[Any]]) -> list[Any]:
        await self._writer.drain()
        try:
            async with asyncio.timeout(self.command_timeout):
                return [await fut for fut in futures]
        except TimeoutError:
            # The reply may still come and would be taken for the next one.
            self._fail(TimeoutError("command timed out; connection closed"))
            raise

    async def execute(self, *args: Any) -> Any:
        """Run one command; error replies raise :class:`ReplyError`."""
        (reply,) = await self._wait(self.send([args]))
        if isinstance(reply, ReplyError):
            raise reply
        return reply

    async def execute_many(
        self, commands: Sequence[Sequence[Any]], *, raise_on_error: bool = False
    ) -> list[Any]:
        """Run ``commands`` in one write; replies, errors included, in order."""
        replies = await self._wait(self.send(commands))
        if raise_on_error:
            for reply in replies:
                if isinstance(reply, ReplyError):
                    raise reply
        return replies

    def pipeline(self) -> Pipeline:
        return Pipeline(self)

    async def close(self) -> None:
        """Close the connection; pending commands fail with ConnectionError."""
        self._read_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._read_task
        self._fail(ConnectionError("connection closed"))
        with contextlib.suppress(OSError):
            await self._writer.wait_closed()

    async def __aenter__(self) -> KVClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


def _copy_error(error: BaseException) -> BaseException:
    # A fresh instance per waiter: raising one exception object from many
    # tasks would chain their tracebacks together.
    return type(error)(*error.args) if isinstance(error, Exception) else error


class Pipeline:
    """Commands collected, then sent in one write by :meth:`execute`."""

    def __init__(self, client: KVClient) -> None:
        self.client = client
        self.commands: list[tuple[Any, ...]] = []

    def __len__(self) -> int:
        return len(self.commands)

    def add(self, *args: Any) -> Pipeline:
        self.commands.append(args)
        return self

    async def execute(self, *, raise_on_error: bool = False) -> list[Any]:
        commands, self.commands = self.commands, []
        if not commands:
            return []
        return await self.client.execute_many(commands, raise_on_error=raise_on_error)
