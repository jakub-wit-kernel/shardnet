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

Out-of-band frames, RESP3 pushes and pub/sub messages, never consume a
future. :class:`PubSub` owns a dedicated connection and puts messages on
a bounded queue; when the consumer falls behind, the reader stops
reading the socket, TCP pushes back, and it is the server that decides
when a subscriber is too slow, as it would for any other client.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any, Final

from shardnet.common.errors import ProtocolError

from .parser import RespParser
from .resp import Push, ReplyError, encode_command

__all__ = ["KVClient", "Message", "Pipeline", "PubSub"]

_READ_SIZE: Final = 64 * 1024
_EVENT_KINDS: Final = frozenset(
    {
        b"message",
        b"pmessage",
        b"subscribe",
        b"unsubscribe",
        b"psubscribe",
        b"punsubscribe",
    }
)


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

    def subscribe_mode(self, on_frame: Callable[[Any], Awaitable[None]]) -> None:
        """Hand every incoming frame to ``on_frame``, as after SUBSCRIBE.

        For raw streaming (the CLI); :class:`PubSub` is the structured way.
        """
        self._on_push = on_frame
        self._is_push = lambda value: True

    async def wait_closed(self) -> None:
        """Wait until the connection is lost or closed."""
        await asyncio.wait([self._read_task])

    def pipeline(self) -> Pipeline:
        return Pipeline(self)

    async def pubsub(self, *, max_queue: int = 1024) -> PubSub:
        """A :class:`PubSub` on a new connection with the same settings."""
        return await PubSub.connect(max_queue=max_queue, **self._params)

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


@dataclass(frozen=True, slots=True)
class Message:
    """A published message; ``pattern`` is set for PSUBSCRIBE matches."""

    channel: bytes
    data: bytes
    pattern: bytes | None = None


_CLOSED: Final = object()


class PubSub:
    """Subscriptions on a dedicated connection.

    ``subscribe`` and friends return once the server confirmed every
    channel. Messages are read with :meth:`get_message` or ``async for``.
    """

    def __init__(self, max_queue: int = 1024) -> None:
        self.channels: set[bytes] = set()
        self.patterns: set[bytes] = set()
        self._queue: asyncio.Queue[Any] = asyncio.Queue(max_queue)
        self._confirm: dict[tuple[bytes, bytes], list[asyncio.Future[None]]] = {}
        self._client: KVClient | None = None
        self._close_marker: asyncio.Task[None] | None = None

    @classmethod
    async def connect(cls, *, max_queue: int = 1024, **params: Any) -> PubSub:
        self = cls(max_queue)
        self._client = await KVClient.connect(
            on_push=self._on_event, is_push=_is_event, **params
        )
        self._client._read_task.add_done_callback(self._lost)
        return self

    @property
    def client(self) -> KVClient:
        if self._client is None:
            raise ConnectionError("not connected")
        return self._client

    async def _on_event(self, frame: Any) -> None:
        kind = bytes(frame[0]).lower()
        if kind == b"message":
            await self._queue.put(Message(frame[1], frame[2]))
        elif kind == b"pmessage":
            await self._queue.put(Message(frame[2], frame[3], frame[1]))
        else:
            name = frame[1] if frame[1] is not None else b""
            target = self.patterns if kind.startswith(b"p") else self.channels
            if kind.endswith(b"unsubscribe"):
                target.discard(name)
            else:
                target.add(name)
            for fut in self._confirm.pop((kind, name), ()):
                if not fut.done():
                    fut.set_result(None)

    def _lost(self, _: object) -> None:
        for futures in self._confirm.values():
            for fut in futures:
                if not fut.done():
                    fut.set_exception(ConnectionError("connection lost"))
        self._confirm.clear()
        # Behind any queued messages, waiting for room if the queue is full.
        self._close_marker = asyncio.ensure_future(self._queue.put(_CLOSED))

    async def _request(self, kind: bytes, names: Sequence[bytes | str]) -> None:
        if not names:
            return
        loop = asyncio.get_running_loop()
        waits = []
        for name in names:
            key = (kind, name.encode() if isinstance(name, str) else name)
            fut = loop.create_future()
            self._confirm.setdefault(key, []).append(fut)
            waits.append(fut)
        self.client.send([[kind.upper(), *names]], expect=False)
        async with asyncio.timeout(self.client.command_timeout):
            await asyncio.gather(*waits)

    async def subscribe(self, *channels: bytes | str) -> None:
        if not channels:
            raise ValueError("subscribe needs at least one channel")
        await self._request(b"subscribe", channels)

    async def psubscribe(self, *patterns: bytes | str) -> None:
        if not patterns:
            raise ValueError("psubscribe needs at least one pattern")
        await self._request(b"psubscribe", patterns)

    async def unsubscribe(self, *channels: bytes | str) -> None:
        """Leave ``channels``, or every channel when none are given."""
        await self._request(b"unsubscribe", channels or sorted(self.channels))

    async def punsubscribe(self, *patterns: bytes | str) -> None:
        await self._request(b"punsubscribe", patterns or sorted(self.patterns))

    async def ping(self, message: bytes | str | None = None) -> Any:
        args = ["PING"] if message is None else ["PING", message]
        return await self.client.execute(*args)

    # A timeout argument, not asyncio.timeout(): a quiet channel is normal,
    # so "no message yet" is a result here rather than an exception.
    async def get_message(self, timeout: float | None = None) -> Message | None:  # noqa: ASYNC109
        """The next message; None on timeout. Raises once disconnected."""
        try:
            async with asyncio.timeout(timeout):
                item = await self._queue.get()
        except TimeoutError:
            return None
        if item is _CLOSED:
            # Keep the marker for any other reader.
            self._queue.put_nowait(_CLOSED)
            raise ConnectionError("pub/sub connection closed")
        message: Message = item
        return message

    async def __aiter__(self) -> AsyncIterator[Message]:
        while True:
            try:
                message = await self.get_message()
            except ConnectionError:
                return
            if message is not None:
                yield message

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()

    async def __aenter__(self) -> PubSub:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


def _is_event(value: Any) -> bool:
    # RESP3 pushes, or the plain arrays RESP2 uses for the same frames.
    if isinstance(value, Push):
        return True
    return (
        isinstance(value, list)
        and len(value) >= 3
        and isinstance(value[0], bytes)
        and value[0].lower() in _EVENT_KINDS
    )
