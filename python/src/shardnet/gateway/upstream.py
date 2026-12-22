# SPDX-License-Identifier: Apache-2.0
"""Connections from the gateway to upstream endpoints.

:class:`UpstreamConnection` is an asyncio ``Protocol`` that drives the
sans-IO :class:`~shardnet.http.parser.ResponseParser` directly rather
than going through :class:`shardnet.http.agent.HttpClient`. A proxy
needs control the client API does not give: the request head and body
are written by the caller, piece by piece, while the response head may
already be arriving; failures must say whether anything was sent; and
after a ``101 Switching Protocols`` the socket must carry raw bytes
rather than WebSocket frames.

The response body is handed out as a
:class:`~shardnet.http.flow.ByteStream` that pauses reading from the
upstream socket while the consumer (the client side of the proxy) lags,
so a fast upstream and a slow client cost a bounded buffer, not the
whole body.

Errors are mapped to three exception types the proxy turns into status
codes: :class:`ConnectError` (nothing was sent; 502, or 504 when the
connect timed out), :class:`UpstreamResetError` (the connection broke;
502) and :class:`UpstreamProtocolError` (the upstream sent invalid
HTTP; 502).
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import Callable
from typing import cast

from shardnet.common.netutil import format_address
from shardnet.http.errors import ParseError
from shardnet.http.flow import ByteStream, WriteFlow
from shardnet.http.parser import (
    ConnectionClosed,
    Data,
    EndOfMessage,
    Limits,
    ResponseHead,
    ResponseParser,
)

__all__ = [
    "ConnectError",
    "UpstreamConnection",
    "UpstreamError",
    "UpstreamProtocolError",
    "UpstreamResetError",
]

RESPONSE_LIMITS = Limits(max_body=None)
"""Response heads are bounded as for requests; bodies are streamed."""


class UpstreamError(Exception):
    """Talking to an upstream endpoint failed."""


class ConnectError(UpstreamError):
    """No connection could be made; nothing was sent."""

    def __init__(self, message: str, *, timed_out: bool = False) -> None:
        super().__init__(message)
        self.timed_out = timed_out


class UpstreamResetError(UpstreamError, ConnectionError):
    """The connection closed or broke in the middle of an exchange."""


class UpstreamProtocolError(UpstreamError):
    """The upstream sent bytes that are not a valid HTTP/1.1 response."""


class UpstreamConnection(asyncio.Protocol):
    """One connection to an endpoint, carrying one exchange at a time."""

    def __init__(self, key: str, *, body_buffer: int = 256 * 1024) -> None:
        self.key = key
        self._body_buffer = body_buffer
        self._parser = ResponseParser(RESPONSE_LIMITS)
        self._flow = WriteFlow()
        self._transport: asyncio.Transport | None = None
        self._head: asyncio.Future[ResponseHead] | None = None
        self._body: ByteStream | None = None
        self._fresh = True
        self._peer_eof = False
        self._tunnel: Callable[[bytes], None] | None = None
        self._tunnel_eof: Callable[[], None] | None = None
        self.requests = 0
        self.idle_since = 0.0
        self.closed = asyncio.get_running_loop().create_future()

    @classmethod
    async def open(
        cls,
        host: str,
        port: int,
        *,
        connect_timeout: float,
        body_buffer: int = 256 * 1024,
    ) -> UpstreamConnection:
        """Connect to ``host:port``; raise :class:`ConnectError` on failure."""
        loop = asyncio.get_running_loop()
        key = format_address(host, port)
        try:
            _, protocol = await asyncio.wait_for(
                loop.create_connection(
                    lambda: cls(key, body_buffer=body_buffer), host, port
                ),
                connect_timeout,
            )
        except TimeoutError:
            raise ConnectError(
                f"connecting to {key} timed out after {connect_timeout:g}s",
                timed_out=True,
            ) from None
        except OSError as e:
            raise ConnectError(
                f"connecting to {key} failed: {e.strerror or e}"
            ) from None
        return protocol

    # -- asyncio.Protocol ----------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._transport = cast(asyncio.Transport, transport)
        sock = self._transport.get_extra_info("socket")
        if sock is not None and sock.family in (socket.AF_INET, socket.AF_INET6):
            with contextlib.suppress(OSError):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def data_received(self, data: bytes) -> None:
        if self._tunnel is not None:
            self._tunnel(data)
            return
        if self._head is None:
            # Bytes nobody asked for: the connection is out of step.
            self.abort()
            return
        self._parser.feed(data)
        self._pump()

    def eof_received(self) -> bool:
        if self._tunnel_eof is not None:
            self._tunnel_eof()
            return True
        if self._head is not None:
            self._peer_eof = True
            self._parser.feed_eof()
            self._pump()
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        self._flow.connection_lost(exc)
        error = UpstreamResetError(f"connection to {self.key} lost")
        if self._head is not None and not self._head.done():
            self._head.set_exception(error)
        if self._body is not None:
            self._body.set_exception(error)
        if self._tunnel_eof is not None:
            self._tunnel_eof()
        if not self.closed.done():
            self.closed.set_result(None)

    def pause_writing(self) -> None:
        self._flow.pause_writing()

    def resume_writing(self) -> None:
        self._flow.resume_writing()

    def _pump(self) -> None:
        try:
            while True:
                event = self._parser.next_event()
                if isinstance(event, ResponseHead):
                    if event.informational and not self._parser.switched:
                        continue  # 100 Continue, 103 Early Hints
                    if self._head is not None and not self._head.done():
                        self._head.set_result(event)
                    if self._parser.switched:
                        return
                elif isinstance(event, Data):
                    if self._body is not None:
                        self._body.feed(event.data)
                elif isinstance(event, EndOfMessage):
                    if self._body is not None:
                        self._body.feed_eof(event.trailers)
                    return
                elif isinstance(event, ConnectionClosed):
                    self._fail(UpstreamResetError(f"{self.key} closed the connection"))
                    return
                else:
                    return
        except ParseError as e:
            if self._peer_eof:
                # A message cut short by the upstream closing is a reset.
                self._fail(UpstreamResetError(f"{self.key} closed mid-response"))
            else:
                detail = f"invalid response from {self.key}: {e.detail}"
                self._fail(UpstreamProtocolError(detail))
            self.abort()

    def _fail(self, error: Exception) -> None:
        if self._head is not None and not self._head.done():
            self._head.set_exception(error)
        elif self._body is not None:
            self._body.set_exception(error)

    # -- exchanges ---------------------------------------------------------

    @property
    def is_closed(self) -> bool:
        return (
            self.closed.done()
            or self._transport is None
            or self._transport.is_closing()
        )

    def begin(self, method: str) -> None:
        """Prepare for a new request sent with ``method``."""
        if self._transport is None or self.is_closed:
            raise UpstreamResetError(f"connection to {self.key} is closed")
        if self._fresh:
            self._parser.method = method.upper()
            self._fresh = False
        else:
            self._parser.start_next(method)
        self.requests += 1
        loop = asyncio.get_running_loop()
        head: asyncio.Future[ResponseHead] = loop.create_future()
        # Retrieve the exception if nobody awaits the head (a failed upload
        # can end the exchange first), so asyncio does not log it.
        head.add_done_callback(lambda f: f.cancelled() or f.exception())
        self._head = head
        transport = self._transport
        self._body = ByteStream(
            high_water=self._body_buffer,
            pause=transport.pause_reading,
            resume=transport.resume_reading,
        )

    def write(self, data: bytes) -> None:
        if self._transport is None or self._flow.closed or self._transport.is_closing():
            raise UpstreamResetError(f"connection to {self.key} is closed")
        self._transport.write(data)

    async def drain(self) -> None:
        """Wait until the upstream accepts more request bytes."""
        try:
            await self._flow.drain()
        except ConnectionResetError:
            raise UpstreamResetError(f"connection to {self.key} lost") from None

    async def response_head(self) -> ResponseHead:
        if self._head is None:
            raise RuntimeError("begin() was not called")
        return await asyncio.shield(self._head)

    @property
    def body(self) -> ByteStream:
        if self._body is None:
            raise RuntimeError("begin() was not called")
        return self._body

    @property
    def reusable(self) -> bool:
        """Whether the last exchange ended cleanly with a persistent connection."""
        return (
            not self.is_closed
            and self._tunnel is None
            and self._parser.keep_alive
            and not self._parser.buffered
            and self._body is not None
            and self._body.at_eof
        )

    def finish(self) -> bool:
        """End the exchange; return whether the connection may be reused.

        From now until the next :meth:`begin`, any byte from the
        upstream is unexpected and closes the connection.
        """
        reusable = self.reusable
        self._head = None
        self._body = None
        if not reusable:
            self.close()
        return reusable

    # -- tunnelling --------------------------------------------------------

    @property
    def switched(self) -> bool:
        return self._parser.switched

    def start_tunnel(
        self, on_data: Callable[[bytes], None], on_eof: Callable[[], None]
    ) -> bytes:
        """After a 101: send raw bytes to ``on_data``; return those already read."""
        if not self._parser.switched or self._transport is None:
            raise RuntimeError("the upstream did not switch protocols")
        self._tunnel = on_data
        self._tunnel_eof = on_eof
        self._body = None
        return self._parser.take_buffered()

    def pause_reading(self) -> None:
        if self._transport is not None and not self._transport.is_closing():
            self._transport.pause_reading()

    def resume_reading(self) -> None:
        if self._transport is not None and not self._transport.is_closing():
            self._transport.resume_reading()

    def write_eof(self) -> None:
        if (
            self._transport is not None
            and not self._transport.is_closing()
            and self._transport.can_write_eof()
        ):
            self._transport.write_eof()

    @property
    def write_paused(self) -> bool:
        return self._flow.paused

    def close(self) -> None:
        if self._transport is not None and not self._transport.is_closing():
            self._transport.close()

    def abort(self) -> None:
        if self._transport is not None:
            self._transport.abort()
