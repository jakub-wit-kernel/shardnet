# SPDX-License-Identifier: Apache-2.0
"""WebSocket connections on asyncio, and upgrading server requests.

:class:`WebSocket` drives a :class:`~.ws_protocol.WebSocketProtocol`
over an asyncio transport owned by someone else (the HTTP server's or
the client's connection protocol), which forwards received bytes to
:meth:`WebSocket.feed_data`. Received messages wait in a bounded queue;
when ``max_queue`` messages are pending, reading from the socket pauses
until the application catches up.

A handler upgrades a request with :func:`upgrade`, or is written as
``async def handler(ws, request)`` and wrapped with
:func:`websocket_route`::

    @router.get("/ws/echo")
    @websocket_route()
    async def echo(ws: WebSocket, request: Request) -> None:
        async for message in ws:
            await ws.send(message)
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Protocol, cast

from shardnet.common.log import get_logger

from .errors import HttpError
from .flow import WriteFlow
from .headers import Headers
from .message import Handler, Request, Response
from .ws_frames import CloseCode, WebSocketError
from .ws_handshake import (
    negotiate_subprotocol,
    server_response_headers,
    validate_upgrade_request,
)
from .ws_protocol import Close, Message, Pong, State, WebSocketProtocol

__all__ = [
    "ConnectionClosedError",
    "WebSocket",
    "upgrade",
    "websocket_route",
]

log = get_logger("http.ws")

_NORMAL_CODES = (CloseCode.NORMAL, CloseCode.GOING_AWAY, CloseCode.NO_STATUS)


class ConnectionClosedError(ConnectionError):
    """The WebSocket is closed; ``code`` and ``reason`` say how."""

    def __init__(self, code: int, reason: str) -> None:
        super().__init__(f"WebSocket closed: {code} {reason}".rstrip())
        self.code = code
        self.reason = reason

    @property
    def ok(self) -> bool:
        """True for a normal closure (1000, 1001 or no status)."""
        return self.code in _NORMAL_CODES


class WebSocket:
    """An open WebSocket connection.

    ``recv()`` returns ``str`` for text and ``bytes`` for binary
    messages; ``async for`` iterates until a normal closure and raises
    :class:`ConnectionClosedError` for an abnormal one.
    """

    def __init__(
        self,
        transport: asyncio.Transport,
        flow: WriteFlow,
        *,
        client: bool,
        subprotocol: str | None = None,
        max_message: int = 1 << 20,
        max_queue: int = 16,
        close_timeout: float = 5.0,
    ) -> None:
        self._transport = transport
        self._flow = flow
        self._protocol = WebSocketProtocol(client=client, max_message=max_message)
        self.subprotocol = subprotocol
        self.close_timeout = close_timeout
        self._messages: collections.deque[str | bytes] = collections.deque()
        self._max_queue = max_queue
        self._reading_paused = False
        self._waiter: asyncio.Future[None] | None = None
        self._pings: dict[bytes, asyncio.Future[None]] = {}
        self._close_frame = asyncio.get_running_loop().create_future()
        self.closed = asyncio.get_running_loop().create_future()
        """Done once the TCP connection is gone."""
        self.close_code: int | None = None
        self.close_reason = ""
        self._initiated: tuple[int, str] | None = None

    @property
    def state(self) -> State:
        return self._protocol.state

    @property
    def open(self) -> bool:
        return self._protocol.state is State.OPEN and not self.closed.done()

    # -- fed by the owning asyncio protocol ---------------------------

    def feed_data(self, data: bytes) -> None:
        try:
            events = self._protocol.receive_data(data)
        except WebSocketError as e:
            log.debug("WebSocket protocol error: %s", e)
            self._protocol.fail(e)
            self._set_close(e.code, e.reason)
            self._flush_nowait()
            self._transport.close()
            return
        for event in events:
            if isinstance(event, Message):
                self._messages.append(event.data)
                if len(self._messages) >= self._max_queue and not self._reading_paused:
                    self._reading_paused = True
                    self._transport.pause_reading()
            elif isinstance(event, Pong):
                waiter = self._pings.pop(event.payload, None)
                if waiter is not None and not waiter.done():
                    waiter.set_result(None)
            elif isinstance(event, Close):
                self._on_close_frame(event)
        self._flush_nowait()
        self._wake()

    def feed_eof(self) -> None:
        self._set_close(CloseCode.ABNORMAL, "connection closed without a close frame")
        self._transport.close()
        self._wake()

    def connection_lost(self, exc: BaseException | None) -> None:
        self._set_close(CloseCode.ABNORMAL, "connection lost")
        for waiter in self._pings.values():
            if not waiter.done():
                waiter.set_exception(
                    ConnectionClosedError(CloseCode.ABNORMAL, "connection lost")
                )
        self._pings.clear()
        if not self.closed.done():
            self.closed.set_result(None)
        self._wake()

    def _on_close_frame(self, event: Close) -> None:
        # Whoever started the handshake decides the reported code.
        if self._initiated is not None:
            self._set_close(*self._initiated)
        else:
            self._set_close(event.code, event.reason)
        if not self._close_frame.done():
            self._close_frame.set_result(None)
        if not self._protocol.client:
            # RFC 6455 7.1.1: the server closes the TCP connection first.
            self._flush_nowait()
            self._transport.close()

    def _set_close(self, code: int, reason: str) -> None:
        if self.close_code is None:
            self.close_code = code
            self.close_reason = reason

    # -- application API ------------------------------------------------

    async def recv(self) -> str | bytes:
        """The next message; raises :class:`ConnectionClosedError` once closed."""
        while not self._messages:
            if self.close_code is not None or self.closed.done():
                raise ConnectionClosedError(
                    self.close_code or CloseCode.ABNORMAL, self.close_reason
                )
            self._waiter = asyncio.get_running_loop().create_future()
            try:
                await self._waiter
            finally:
                self._waiter = None
        message = self._messages.popleft()
        if self._reading_paused and len(self._messages) < self._max_queue // 2:
            self._reading_paused = False
            self._transport.resume_reading()
        return message

    async def __aiter__(self) -> AsyncIterator[str | bytes]:
        while True:
            try:
                yield await self.recv()
            except ConnectionClosedError as e:
                if e.ok:
                    return
                raise

    async def send(
        self, data: str | bytes, *, fragment_size: int | None = None
    ) -> None:
        """Send a text (``str``) or binary (``bytes``) message."""
        self._check_open()
        self._protocol.send(data, fragment_size=fragment_size)
        await self._flush()

    async def ping(self, payload: bytes = b"") -> None:
        """Send a ping and wait for the matching pong.

        Bound the wait with ``asyncio.wait_for`` or ``asyncio.timeout``.
        """
        self._check_open()
        if payload in self._pings:
            raise ValueError("a ping with this payload is already in flight")
        waiter = asyncio.get_running_loop().create_future()
        self._pings[payload] = waiter
        self._protocol.ping(payload)
        await self._flush()
        try:
            await waiter
        finally:
            self._pings.pop(payload, None)

    async def close(self, code: int = CloseCode.NORMAL, reason: str = "") -> None:
        """Run the close handshake, bounded by ``close_timeout``.

        Waits for the peer's close frame and then for the TCP connection
        to end; whatever is still open after the timeout is aborted.
        """
        if self._protocol.state is State.OPEN and not self.closed.done():
            self._initiated = (code, reason)
            self._protocol.close(code, reason)
            with contextlib.suppress(ConnectionError):
                await self._flush()
        try:
            await asyncio.wait_for(
                asyncio.shield(self._close_frame), self.close_timeout
            )
            if self._protocol.client:
                # Give the server the chance to close TCP first.
                await asyncio.wait_for(asyncio.shield(self.closed), self.close_timeout)
        except TimeoutError:
            log.debug("WebSocket close handshake timed out")
            self._set_close(CloseCode.ABNORMAL, "close handshake timed out")
            self._transport.abort()
        else:
            self._transport.close()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(asyncio.shield(self.closed), self.close_timeout)
        self._set_close(code, reason)

    def _check_open(self) -> None:
        if not self.open:
            raise ConnectionClosedError(
                self.close_code or CloseCode.ABNORMAL, self.close_reason
            )

    async def _flush(self) -> None:
        data = self._protocol.data_to_send()
        if data:
            if self._flow.closed:
                raise ConnectionClosedError(CloseCode.ABNORMAL, "connection lost")
            self._transport.write(data)
        await self._flow.drain()

    def _flush_nowait(self) -> None:
        data = self._protocol.data_to_send()
        if data and not self._transport.is_closing():
            self._transport.write(data)

    def _wake(self) -> None:
        if self._waiter is not None and not self._waiter.done():
            self._waiter.set_result(None)


class ProtocolSwitcher(Protocol):
    """What a server connection offers a request for switching protocols."""

    def __call__(
        self,
        headers: Headers,
        factory: Callable[[asyncio.Transport, WriteFlow], WebSocket],
    ) -> WebSocket: ...


async def upgrade(
    request: Request,
    *,
    subprotocols: Sequence[str] = (),
    allowed_origins: Sequence[str] | None = None,
    max_message: int = 1 << 20,
    max_queue: int = 16,
    close_timeout: float = 5.0,
) -> WebSocket:
    """Accept a WebSocket upgrade request and return the open connection.

    Raises :class:`HttpError` (400, 403, 426) for a bad handshake, before
    anything is sent, so the handler can let it propagate as a response.
    """
    switch = cast(ProtocolSwitcher | None, request.switch_protocols)
    if switch is None:
        # Not an upgrade the server can honour, e.g. one with a body.
        raise HttpError(400, "this request cannot switch protocols")
    key = validate_upgrade_request(
        request.method,
        request.version,
        request.headers,
        allowed_origins=allowed_origins,
    )
    chosen = negotiate_subprotocol(request.headers, subprotocols)

    def factory(transport: asyncio.Transport, flow: WriteFlow) -> WebSocket:
        return WebSocket(
            transport,
            flow,
            client=False,
            subprotocol=chosen,
            max_message=max_message,
            max_queue=max_queue,
            close_timeout=close_timeout,
        )

    return switch(server_response_headers(key, chosen), factory)


def websocket_route(
    *,
    subprotocols: Sequence[str] = (),
    allowed_origins: Sequence[str] | None = None,
    max_message: int = 1 << 20,
) -> Callable[[Callable[[WebSocket, Request], Awaitable[None]]], Handler]:
    """Turn ``async def fn(ws, request)`` into a request handler.

    The wrapper upgrades the request, runs ``fn`` and closes the
    connection afterwards: normally (1000) if ``fn`` returned, with 1011
    if it raised.
    """

    def decorate(fn: Callable[[WebSocket, Request], Awaitable[None]]) -> Handler:
        async def handler(request: Request) -> Response:
            ws = await upgrade(
                request,
                subprotocols=subprotocols,
                allowed_origins=allowed_origins,
                max_message=max_message,
            )
            try:
                await fn(ws, request)
            except ConnectionClosedError:
                pass
            except Exception:
                log.exception("WebSocket handler failed")
                await ws.close(CloseCode.INTERNAL_ERROR, "internal error")
            else:
                await ws.close()
            return Response(b"", status=101)

        return handler

    return decorate
