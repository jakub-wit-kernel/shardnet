# SPDX-License-Identifier: Apache-2.0
"""Tunnelling an upgraded connection (WebSocket and friends) after a 101.

Once the upstream has answered ``101 Switching Protocols`` the gateway
stops speaking HTTP on both connections and copies bytes in both
directions without interpreting them, so any protocol that upgrades
from HTTP/1.1 works, not only WebSocket.

:mod:`shardnet.http` hands an upgraded server connection to an object
built by a factory passed to ``request.switch_protocols``. That API is
typed for its own :class:`~shardnet.http.websocket.WebSocket`; the
server only calls ``feed_data``, ``feed_eof``, ``connection_lost``,
``open`` and ``close`` on it, so :class:`Tunnel` implements exactly
that surface and is passed through a cast. This adapter is how the
gateway gets raw bytes out of a server built for WebSockets.

Backpressure works per direction: when the receiving side's write
buffer is full, reading from the sending side pauses until it drains.
Half-closes are passed on (EOF from one side becomes a write EOF on the
other); the tunnel ends when both directions are done, when either
connection is lost, or after ``idle_timeout`` without traffic.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Coroutine
from typing import TYPE_CHECKING, Any, cast

from .upstream import UpstreamConnection, UpstreamError

if TYPE_CHECKING:
    from shardnet.http.flow import WriteFlow
    from shardnet.http.websocket import WebSocket

__all__ = ["Tunnel"]


class Tunnel:
    """Copies bytes between a client transport and an upstream connection."""

    def __init__(self, upstream: UpstreamConnection, idle_timeout: float) -> None:
        self._upstream = upstream
        self._idle_timeout = idle_timeout
        self._client: asyncio.Transport | None = None
        self._client_flow: WriteFlow | None = None
        loop = asyncio.get_running_loop()
        self._done: asyncio.Future[None] = loop.create_future()
        self._client_eof = False
        self._upstream_eof = False
        self._client_paused = False
        self._upstream_paused = False
        self._tasks: set[asyncio.Task[None]] = set()
        self._idle: asyncio.TimerHandle | None = None
        self.bytes_up = 0
        self.bytes_down = 0

    # -- set-up --------------------------------------------------------------

    def attach(self, transport: asyncio.Transport, flow: WriteFlow) -> WebSocket:
        """The factory given to ``switch_protocols``; starts the copying."""
        self._client = transport
        self._client_flow = flow
        leftover = self._upstream.start_tunnel(
            self._from_upstream, self._on_upstream_eof
        )
        self._spawn(self._watch_upstream())
        self._touch()
        if leftover:
            self._from_upstream(leftover)
        return cast("WebSocket", self)

    async def wait(self) -> None:
        """Return once the tunnel has ended and both sides are closed."""
        await asyncio.shield(self._done)

    # -- the surface the HTTP server calls -------------------------------------

    @property
    def open(self) -> bool:
        return not self._done.done()

    def feed_data(self, data: bytes) -> None:
        """Bytes from the client."""
        self._touch()
        self.bytes_up += len(data)
        try:
            self._upstream.write(data)
        except UpstreamError:
            self._finish()
            return
        if self._upstream.write_paused and not self._client_paused:
            self._client_paused = True
            self._pause_client()
            self._spawn(self._resume_client())

    def feed_eof(self) -> None:
        """The client half-closed: pass it on."""
        self._client_eof = True
        self._upstream.write_eof()
        if self._upstream_eof:
            self._finish()

    def connection_lost(self, exc: BaseException | None) -> None:
        self._finish()

    async def close(self, code: int = 1000, reason: str = "") -> None:
        """End the tunnel (server drain or shutdown); the arguments are unused."""
        self._finish()
        await self.wait()

    # -- the upstream side ---------------------------------------------------

    def _from_upstream(self, data: bytes) -> None:
        client = self._client
        if client is None or client.is_closing():
            return
        self._touch()
        self.bytes_down += len(data)
        client.write(data)
        flow = self._client_flow
        if flow is not None and flow.paused and not self._upstream_paused:
            self._upstream_paused = True
            self._upstream.pause_reading()
            self._spawn(self._resume_upstream(flow))

    def _on_upstream_eof(self) -> None:
        if self._upstream_eof:
            return
        self._upstream_eof = True
        client = self._client
        if client is not None and not client.is_closing() and client.can_write_eof():
            client.write_eof()
        if self._client_eof:
            self._finish()

    async def _watch_upstream(self) -> None:
        await self._upstream.closed
        self._finish()

    # -- flow control and lifetime -------------------------------------------

    def _pause_client(self) -> None:
        if self._client is not None and not self._client.is_closing():
            self._client.pause_reading()

    async def _resume_client(self) -> None:
        with contextlib.suppress(UpstreamError):
            await self._upstream.drain()
            self._client_paused = False
            if self._client is not None and not self._client.is_closing():
                self._client.resume_reading()

    async def _resume_upstream(self, flow: WriteFlow) -> None:
        with contextlib.suppress(ConnectionError):
            await flow.drain()
            self._upstream_paused = False
            self._upstream.resume_reading()

    def _touch(self) -> None:
        if self._done.done():
            return
        if self._idle is not None:
            self._idle.cancel()
        self._idle = asyncio.get_running_loop().call_later(
            self._idle_timeout, self._finish
        )

    def _spawn(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.get_running_loop().create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _finish(self) -> None:
        if self._done.done():
            return
        if self._idle is not None:
            self._idle.cancel()
            self._idle = None
        self._upstream.close()
        if self._client is not None and not self._client.is_closing():
            self._client.close()
        current = asyncio.current_task()
        for task in self._tasks:
            if task is not current:
                task.cancel()
        self._done.set_result(None)
