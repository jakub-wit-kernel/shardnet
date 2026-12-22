# SPDX-License-Identifier: Apache-2.0
"""Backpressure between asyncio protocols and the code that uses them.

asyncio ``Protocol`` callbacks push bytes as fast as the kernel delivers
them. :class:`ByteStream` is the bounded hand-off from a protocol to an
async consumer: once more than ``high_water`` bytes are queued it calls
``pause`` (``transport.pause_reading``), and once the consumer has
drained it below ``low_water`` it calls ``resume``. Memory per stream is
therefore bounded by the high-water mark plus one read.

:class:`WriteFlow` is the other direction: it turns the transport's
``pause_writing``/``resume_writing`` callbacks into an awaitable
``drain()`` so a fast producer waits for a slow peer.
"""

from __future__ import annotations

import asyncio
import collections
from collections.abc import AsyncIterator, Callable

from .errors import BodyTooLargeError
from .headers import Headers

__all__ = ["ByteStream", "WriteFlow"]


def _noop() -> None:
    return None


class ByteStream:
    """An async, bounded queue of received bytes ending in EOF or an error."""

    def __init__(
        self,
        *,
        high_water: int = 256 * 1024,
        pause: Callable[[], None] = _noop,
        resume: Callable[[], None] = _noop,
        on_first_wait: Callable[[], None] = _noop,
    ) -> None:
        self._chunks: collections.deque[bytes] = collections.deque()
        self._size = 0
        self._eof = False
        self._exc: BaseException | None = None
        self._waiter: asyncio.Future[None] | None = None
        self._high = high_water
        self._low = high_water // 4
        self._pause = pause
        self._resume = resume
        self._paused = False
        self._on_first_wait: Callable[[], None] | None = on_first_wait
        self.trailers = Headers()

    @property
    def buffered(self) -> int:
        return self._size

    @property
    def at_eof(self) -> bool:
        """True once EOF was fed and every byte has been read."""
        return self._eof and not self._chunks

    @property
    def finished(self) -> bool:
        """True once the producer is done, by EOF or by an error."""
        return self._eof or self._exc is not None

    def feed(self, data: bytes) -> None:
        if self._eof:
            raise RuntimeError("feed() after feed_eof()")
        if not data:
            return
        self._chunks.append(data)
        self._size += len(data)
        if self._size > self._high and not self._paused:
            self._paused = True
            self._pause()
        self._wake()

    def feed_eof(self, trailers: Headers | None = None) -> None:
        if trailers is not None:
            self.trailers = trailers
        self._eof = True
        self._wake()

    def set_exception(self, exc: BaseException) -> None:
        """Fail the current and every later read with ``exc``."""
        if self._exc is None and not self._eof:
            self._exc = exc
        self._wake()

    async def read(self, max_bytes: int = -1) -> bytes:
        """Up to ``max_bytes`` (default: one received chunk); b"" at EOF."""
        while not self._chunks:
            if self._exc is not None:
                raise self._exc
            if self._eof:
                return b""
            await self._wait()
        chunk = self._chunks.popleft()
        if 0 < max_bytes < len(chunk):
            self._chunks.appendleft(chunk[max_bytes:])
            chunk = chunk[:max_bytes]
        self._size -= len(chunk)
        if self._paused and self._size <= self._low:
            self._paused = False
            self._resume()
        return chunk

    async def read_all(self, limit: int | None = None) -> bytes:
        """Everything up to EOF; raise BodyTooLargeError past ``limit``."""
        parts: list[bytes] = []
        total = 0
        while chunk := await self.read():
            total += len(chunk)
            if limit is not None and total > limit:
                raise BodyTooLargeError(f"body exceeds {limit} bytes")
            parts.append(chunk)
        return b"".join(parts)

    async def __aiter__(self) -> AsyncIterator[bytes]:
        while chunk := await self.read():
            yield chunk

    async def _wait(self) -> None:
        if self._on_first_wait is not None:
            hook, self._on_first_wait = self._on_first_wait, None
            hook()
        self._waiter = asyncio.get_running_loop().create_future()
        try:
            await self._waiter
        finally:
            self._waiter = None

    def _wake(self) -> None:
        if self._waiter is not None and not self._waiter.done():
            self._waiter.set_result(None)


class WriteFlow:
    """Awaitable write backpressure for a protocol's transport."""

    def __init__(self) -> None:
        self._paused = False
        self._waiters: collections.deque[asyncio.Future[None]] = collections.deque()
        self._lost: BaseException | None = None
        self.closed = False

    @property
    def paused(self) -> bool:
        return self._paused

    def pause_writing(self) -> None:
        self._paused = True

    def resume_writing(self) -> None:
        self._paused = False
        self._release(None)

    def connection_lost(self, exc: BaseException | None) -> None:
        self.closed = True
        self._lost = exc or ConnectionResetError("connection lost")
        self._release(self._lost)

    async def drain(self) -> None:
        """Return once the transport will accept more data."""
        if self.closed:
            raise ConnectionResetError("connection lost") from self._lost
        if not self._paused:
            return
        waiter = asyncio.get_running_loop().create_future()
        self._waiters.append(waiter)
        await waiter

    def _release(self, exc: BaseException | None) -> None:
        while self._waiters:
            waiter = self._waiters.popleft()
            if waiter.done():
                continue
            if exc is None:
                waiter.set_result(None)
            else:
                waiter.set_exception(ConnectionResetError(str(exc)))
