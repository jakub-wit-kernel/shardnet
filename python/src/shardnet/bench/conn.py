# SPDX-License-Identifier: Apache-2.0
"""Client connections built on asyncio Protocols.

A connection keeps a FIFO of the intended send times of its in-flight
requests. Replies come back in order, so each completed reply pops the
oldest time and its latency is ``now - intended``. In a closed loop the
intended time is the actual send time; in an open loop it is the
scheduled time, which is what corrects for coordinated omission.

Connections never decide what to send. They report freed pipeline slots
to a :class:`ConnListener` (the load model), which sends more. Failures
are classified once per connection (see
:class:`~shardnet.bench.stats.ErrorKind`) and the connection is then
dropped; the load model opens a new one. A TCP stream cannot be
resynchronised after a timeout or a malformed reply anyway.

The request timeout is a no-progress timeout: it fires when the oldest
outstanding request has waited ``timeout`` since it was sent or since
the previous reply, whichever is later. Checking one timestamp per
connection keeps the sweep cheap with thousands of connections.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Callable
from typing import Protocol, cast

from shardnet.common.errors import ProtocolError

from .stats import ErrorKind, Recorder
from .wire.base import Codec

__all__ = ["Conn", "ConnListener", "StreamConn", "open_stream"]

Clock = Callable[[], int]


class Conn(Protocol):
    """What a load model needs from a connection of any transport."""

    @property
    def alive(self) -> bool: ...

    @property
    def pending(self) -> int: ...

    def send(self, intended_ns: int, count: int = 1) -> None: ...

    def expire(self, now_ns: int) -> None: ...

    def close(self) -> None: ...


class ConnListener(Protocol):
    """Receives connection events; implemented by the load models."""

    def on_capacity(self, conn: Conn, freed: int) -> None:
        """``freed`` in-flight slots of ``conn`` became free."""

    def on_closed(self, conn: Conn) -> None:
        """``conn`` is gone, whether it failed or was closed."""


class StreamConn(asyncio.Protocol):
    """One TCP connection carrying pipelined requests of a codec."""

    def __init__(
        self,
        codec: Codec,
        recorder: Recorder,
        listener: ConnListener,
        *,
        timeout_ns: int,
        clock: Clock = time.monotonic_ns,
        registry: set[Conn] | None = None,
    ) -> None:
        self._codec = codec
        self._registry = registry
        self._parser = codec.new_parser()
        self._recorder = recorder
        self._listener = listener
        self._timeout_ns = timeout_ns
        self._clock = clock
        self._transport: asyncio.Transport | None = None
        self._inflight: deque[int] = deque()
        self._alive = False
        self._failed = False
        self._closing = False  # we are closing: end of run
        self._draining = False  # the server said it closes after its replies
        self._last_progress_ns = 0

    # -- Conn interface ------------------------------------------------

    @property
    def alive(self) -> bool:
        """Open and willing to take requests."""
        return self._alive and not self._closing and not self._draining

    @property
    def pending(self) -> int:
        return len(self._inflight)

    def send(self, intended_ns: int, count: int = 1) -> None:
        if not self.alive or self._transport is None or count <= 0:
            return
        if not self._inflight:
            self._last_progress_ns = self._clock()
        if count == 1:
            self._inflight.append(intended_ns)
        else:
            self._inflight.extend([intended_ns] * count)
        self._transport.write(self._codec.burst(count))

    def expire(self, now_ns: int) -> None:
        if (
            self._inflight
            and self._alive
            and now_ns - self._last_progress_ns > self._timeout_ns
        ):
            self._fail(ErrorKind.TIMEOUT, now_ns)

    def close(self) -> None:
        """Drop the connection without counting an error."""
        self._closing = True
        if self._transport is not None:
            self._transport.abort()

    # -- asyncio.Protocol ----------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._transport = cast(asyncio.Transport, transport)
        self._alive = True
        if self._registry is not None:
            self._registry.add(self)

    def data_received(self, data: bytes) -> None:
        now = self._clock()
        self._recorder.record_bytes(len(data), now)
        try:
            codes = self._parser.feed(data)
        except ProtocolError:
            self._fail(ErrorKind.PROTOCOL, now)
            return
        if codes:
            self._complete(codes, now)

    def eof_received(self) -> bool | None:
        return None  # close our side too; connection_lost follows

    def connection_lost(self, exc: Exception | None) -> None:
        was_alive = self._alive
        self._alive = False
        if not self._failed and not self._closing:
            now = self._clock()
            try:
                codes = self._parser.eof()
            except ProtocolError:
                codes = []
            if codes:
                self._complete(codes, now)
            if self._inflight:
                self._recorder.record_error(ErrorKind.CLOSED, now)
        self._inflight.clear()
        self._transport = None
        if self._registry is not None:
            self._registry.discard(self)
        if was_alive:
            self._listener.on_closed(self)

    # -- internals -----------------------------------------------------

    def _complete(self, codes: list[str], now: int) -> None:
        inflight = self._inflight
        if len(codes) > len(inflight):
            self._fail(ErrorKind.PROTOCOL, now)
            return
        record = self._recorder.record
        for code in codes:
            record(now - inflight.popleft(), now, code)
        self._last_progress_ns = now
        if self._parser.close_after:
            # Stop sending; requests already pipelined behind the closing
            # reply will fail as "closed" when the server hangs up.
            self._draining = True
        if self._draining:
            if not inflight and self._transport is not None:
                self._transport.close()
            return
        self._listener.on_capacity(self, len(codes))

    def _fail(self, kind: ErrorKind, now: int) -> None:
        if self._failed:
            return
        self._failed = True
        self._recorder.record_error(kind, now)
        if self._transport is not None:
            self._transport.abort()


async def open_stream(
    host: str,
    port: int,
    codec: Codec,
    recorder: Recorder,
    listener: ConnListener,
    *,
    request_timeout: float,
    connect_timeout: float,
    clock: Clock = time.monotonic_ns,
    registry: set[Conn] | None = None,
) -> StreamConn:
    """Connect a :class:`StreamConn`; raises ``OSError`` or ``TimeoutError``.

    ``registry`` receives the connection as soon as the socket is up,
    so the caller can close it even if this coroutine is cancelled
    between the connect and the return.
    """
    loop = asyncio.get_running_loop()
    timeout_ns = int(request_timeout * 1e9)
    _, conn = await asyncio.wait_for(
        loop.create_connection(
            lambda: StreamConn(
                codec,
                recorder,
                listener,
                timeout_ns=timeout_ns,
                clock=clock,
                registry=registry,
            ),
            host,
            port,
        ),
        connect_timeout,
    )
    return conn
