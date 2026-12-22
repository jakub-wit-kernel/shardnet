# SPDX-License-Identifier: Apache-2.0
"""The asyncio HTTP/1.1 server.

Each accepted socket gets an :class:`HttpConnection`, an asyncio
``Protocol``. Its callbacks only feed bytes to the sans-IO parser; a
single task per connection reads request heads, runs the handler and
writes the response, one request at a time, so pipelined requests are
answered in order and never run concurrently on one connection.

While a handler runs, ``data_received`` pushes body events from the
parser straight into the request's :class:`~.flow.ByteStream`, which
pauses the transport when the handler reads slower than the client
sends. Responses honour the transport's write backpressure.

Malformed requests are answered with the status their
:class:`~.errors.ParseError` carries, then the connection is closed:
after a framing error the next message boundary is unknown.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import AsyncIterable, Callable
from dataclasses import dataclass, field
from typing import cast

from shardnet.common.log import get_logger
from shardnet.common.netutil import bind_tcp

from .dates import DateCache
from .errors import HttpError, ParseError
from .flow import ByteStream, WriteFlow
from .headers import Headers
from .message import Handler, Request, Response
from .parser import (
    ConnectionClosed,
    Data,
    EndOfMessage,
    Limits,
    Pending,
    RequestHead,
    RequestParser,
)
from .websocket import WebSocket
from .wire import LAST_CHUNK, encode_chunk, encode_response_head

__all__ = ["HttpConnection", "HttpServer", "ServerConfig"]

log = get_logger("http")


@dataclass(frozen=True)
class ServerConfig:
    """Tunables for :class:`HttpServer`; every limit a client controls."""

    limits: Limits = field(default_factory=Limits)
    body_buffer: int = 256 * 1024
    """Request body bytes buffered before reading from the socket pauses."""
    idle_timeout: float = 30.0
    """Seconds a keep-alive connection may wait for its next request."""
    header_timeout: float = 10.0
    """Seconds from the first byte of a request until its head is complete.
    A fixed budget, so trickling bytes (slowloris) does not extend it."""
    body_timeout: float = 30.0
    """Seconds a request body may stall while the handler waits for it."""
    write_timeout: float = 30.0
    """Seconds a response write may wait for a client that stopped reading."""
    max_requests: int = 1000
    """Requests served per connection before it is closed (0: no limit)."""
    max_pipelined: int = 64 * 1024
    discard_limit: int = 64 * 1024
    """Unread request body the server will read and drop to keep a
    connection alive after the handler responded; more than this closes."""
    """Bytes of not-yet-served pipelined requests to buffer before reading
    from the socket pauses."""
    server_name: str | None = "shardnet"
    """Value of the Server header, or None to omit it."""


class HttpConnection(asyncio.Protocol):
    """One client connection: parser, flow control and the serving task."""

    def __init__(self, server: HttpServer) -> None:
        self._server = server
        self._config = server.config
        self._parser = RequestParser(self._config.limits)
        self._flow = WriteFlow()
        self._wakeup = asyncio.Event()
        self._transport: asyncio.Transport | None = None
        self._task: asyncio.Task[None] | None = None
        self._body: ByteStream | None = None
        self._body_error: ParseError | None = None
        self._reading_paused = False
        self._body_timer: asyncio.TimerHandle | None = None
        self._upgraded: WebSocket | None = None
        self._closing_ws: asyncio.Task[None] | None = None
        self.peer: tuple[str, int] | None = None
        self.requests = 0
        self.closed = asyncio.get_running_loop().create_future()

    # -- asyncio.Protocol callbacks ------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._transport = cast(asyncio.Transport, transport)
        _set_nodelay(self._transport)
        peer = self._transport.get_extra_info("peername")
        self.peer = (peer[0], peer[1]) if isinstance(peer, tuple) else None
        self._server.connections.add(self)
        self._task = asyncio.get_running_loop().create_task(self._serve())

    def data_received(self, data: bytes) -> None:
        if self._upgraded is not None:
            self._upgraded.feed_data(data)
            return
        self._parser.feed(data)
        self._pump()
        self._arm_body_timer()

    def eof_received(self) -> bool:
        if self._upgraded is not None:
            self._upgraded.feed_eof()
            return True
        self._parser.feed_eof()
        self._pump()
        # Keep the write side open so a pending response still goes out.
        return True

    def connection_lost(self, exc: Exception | None) -> None:
        self._flow.connection_lost(exc)
        self._cancel_body_timer()
        if self._body is not None:
            self._body.set_exception(ConnectionResetError("client disconnected"))
        self._server.connections.discard(self)
        if self._upgraded is not None:
            # The WebSocket handler learns about it from ConnectionClosedError.
            self._upgraded.connection_lost(exc)
        elif self._task is not None and not self._task.done():
            self._task.cancel()
        if not self.closed.done():
            self.closed.set_result(None)

    @property
    def reading_paused(self) -> bool:
        """Whether the socket is paused because the server is behind."""
        return self._reading_paused

    def pause_writing(self) -> None:
        self._flow.pause_writing()

    def resume_writing(self) -> None:
        self._flow.resume_writing()

    # -- reading ---------------------------------------------------------

    def _pump(self) -> None:
        """Move parsed body events into the active request's stream."""
        body = self._body
        if body is None or body.finished:
            # Between requests, or a pipelined request behind a running
            # handler: let the head reader look, but bound what we buffer.
            if self._parser.buffered > self._config.max_pipelined:
                self._pause_reading()
            self._wakeup.set()
            return
        try:
            while True:
                event = self._parser.next_event()
                if isinstance(event, Data):
                    body.feed(event.data)
                elif isinstance(event, EndOfMessage):
                    body.feed_eof(event.trailers)
                    return
                else:
                    return
        except ParseError as e:
            self._body_error = e
            body.set_exception(e)

    def _pause_reading(self) -> None:
        if not self._reading_paused and self._transport is not None:
            self._reading_paused = True
            self._transport.pause_reading()
        # The handler is behind, not the client: the stall timer stops.
        self._cancel_body_timer()

    def _resume_reading(self) -> None:
        if self._reading_paused and self._transport is not None:
            self._reading_paused = False
            self._transport.resume_reading()
        self._arm_body_timer()

    def _arm_body_timer(self) -> None:
        """(Re)start the body stall timer while a body is still arriving."""
        self._cancel_body_timer()
        body = self._body
        if body is None or body.finished or self._reading_paused:
            return
        loop = asyncio.get_running_loop()
        self._body_timer = loop.call_later(
            self._config.body_timeout, self._body_timed_out
        )

    def _cancel_body_timer(self) -> None:
        if self._body_timer is not None:
            self._body_timer.cancel()
            self._body_timer = None

    def _body_timed_out(self) -> None:
        self._body_timer = None
        if self._body is not None and not self._body.finished:
            self._body_error = ParseError("request body timed out", status=408)
            self._body.set_exception(self._body_error)

    async def _read_head(self) -> RequestHead | None:
        """The next request head, or None once the client has gone.

        An idle connection is closed silently after ``idle_timeout``; a
        request whose head is still incomplete ``header_timeout`` after
        its first byte gets 408.
        """
        loop = asyncio.get_running_loop()
        idle_deadline = loop.time() + self._config.idle_timeout
        head_deadline: float | None = None
        while True:
            event = self._parser.next_event()
            if isinstance(event, RequestHead):
                return event
            if isinstance(event, ConnectionClosed):
                return None
            if event is not Pending.NEED_DATA:
                raise RuntimeError(f"unexpected parser event {event!r}")
            if self._server.draining and self._parser.idle:
                return None
            if head_deadline is None and not self._parser.idle:
                head_deadline = loop.time() + self._config.header_timeout
            deadline = idle_deadline if head_deadline is None else head_deadline
            remaining = deadline - loop.time()
            if remaining <= 0:
                if head_deadline is None:
                    return None
                raise ParseError("request header timed out", status=408)
            self._resume_reading()
            self._wakeup.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wakeup.wait(), remaining)

    # -- serving ---------------------------------------------------------

    async def _serve(self) -> None:
        try:
            while True:
                head = await self._read_head()
                if head is None or not await self._handle(head):
                    break
                self._parser.start_next()
        except ParseError as e:
            await self._send_error(e)
        except (ConnectionError, asyncio.CancelledError):
            pass
        except Exception:
            log.exception("connection from %s failed", self.peer)
        finally:
            self._close()

    async def _handle(self, head: RequestHead) -> bool:
        """Serve one request; return whether the connection stays open."""
        self.requests += 1
        continue_sent = False

        def send_continue() -> None:
            # The handler wants the body: tell the client to send it.
            nonlocal continue_sent
            if head.expect_continue and not self._flow.closed:
                continue_sent = True
                self._write(b"HTTP/1.1 100 Continue\r\n\r\n")

        body = ByteStream(
            high_water=self._config.body_buffer,
            pause=self._pause_reading,
            resume=self._resume_reading,
            on_first_wait=send_continue,
        )
        self._body = body
        self._body_error = None
        self._pump()
        # Body bytes that arrived with the head were buffered before this
        # stream existed, and past max_pipelined that paused reading as if
        # they were pipelined requests. The stream only resumes reading if
        # it paused it itself, so hand flow control over to it here, unless
        # it is already over its own high-water mark.
        if not body.finished and body.buffered <= self._config.body_buffer:
            self._resume_reading()
        self._arm_body_timer()
        request = Request(
            head, body, client=self.peer, max_body=self._config.limits.max_body
        )
        if head.upgrade is not None and not head.chunked and not head.content_length:
            request.switch_protocols = self._switch_protocols
        response = await self._call_handler(request)
        if self._upgraded is not None:
            ws = self._upgraded
            if ws.open:
                await ws.close()
            return False
        limit = self._config.max_requests
        keep_alive = head.keep_alive and self._body_error is None
        keep_alive = keep_alive and not self._server.draining
        if limit and self.requests >= limit:
            keep_alive = False
        if head.expect_continue and not continue_sent and not body.finished:
            # RFC 9110 10.1.1: the client may never send the body we did
            # not ask for, so the next message boundary is unknown.
            keep_alive = False
        keep_alive = await self._write_response(request, response, keep_alive)
        if keep_alive:
            keep_alive = await self._discard_body(body)
        self._body = None
        self._cancel_body_timer()
        return keep_alive

    async def _discard_body(self, body: ByteStream) -> bool:
        """Skip whatever body the handler left unread, within limits."""
        if self._body_error is not None:
            return False
        try:
            await body.read_all(self._config.discard_limit)
        except (HttpError, ConnectionError):
            return False
        return self._body_error is None

    def _switch_protocols(
        self,
        headers: Headers,
        factory: Callable[[asyncio.Transport, WriteFlow], WebSocket],
    ) -> WebSocket:
        """Answer 101 and hand the connection to a WebSocket."""
        body = self._body
        if self._upgraded is not None or self._transport is None:
            raise RuntimeError("the connection cannot switch protocols now")
        if body is None or not body.finished or self._body_error is not None:
            raise RuntimeError("the request body is still being received")
        headers.setdefault("Date", self._server.date.now())
        if self._config.server_name:
            headers.setdefault("Server", self._config.server_name)
        self._write(encode_response_head(101, headers))
        ws = factory(self._transport, self._flow)
        self._upgraded = ws
        self._cancel_body_timer()
        self._resume_reading()
        leftover = self._parser.take_buffered()
        if leftover:
            ws.feed_data(leftover)
        return ws

    async def _call_handler(self, request: Request) -> Response:
        try:
            return await self._server.handler(request)
        except HttpError as e:
            return Response.from_error(e)
        except (ConnectionError, asyncio.CancelledError):
            raise
        except Exception:
            log.exception("handler failed for %s %s", request.method, request.target)
            return Response.from_error(HttpError(500))

    # -- writing ---------------------------------------------------------

    async def _drain(self) -> None:
        """Wait for write buffer space, at most ``write_timeout``."""
        if not self._flow.paused:
            return
        try:
            await asyncio.wait_for(self._flow.drain(), self._config.write_timeout)
        except TimeoutError:
            self._abort()
            raise ConnectionResetError("client stopped reading") from None

    def _write(self, data: bytes) -> None:
        if self._transport is None or self._flow.closed:
            raise ConnectionResetError("connection closed")
        self._transport.write(data)

    def _base_headers(self, response: Response) -> Headers:
        headers = response.headers.copy()
        headers.setdefault("Date", self._server.date.now())
        if self._config.server_name:
            headers.setdefault("Server", self._config.server_name)
        headers.remove("Connection")
        return headers

    async def _write_response(
        self, request: Request, response: Response, keep_alive: bool
    ) -> bool:
        """Send ``response``; return the final keep-alive decision."""
        status = response.status
        headers = self._base_headers(response)
        bodyless_status = status < 200 or status in (204, 304)
        send_body = not bodyless_status and request.method != "HEAD"
        stream = response.stream
        length: int | None
        if stream is None:
            length = len(response.body)
        elif "content-length" in headers:
            length = _declared_length(headers)
        else:
            length = None
        if bodyless_status:
            headers.remove("Content-Length")
            headers.remove("Transfer-Encoding")
        elif length is not None:
            headers.set("Content-Length", str(length))
        elif request.version >= (1, 1):
            headers.set("Transfer-Encoding", "chunked")
        else:
            keep_alive = False  # HTTP/1.0 without a length: close delimits it
        if not keep_alive:
            headers.set("Connection", "close")
        elif request.version < (1, 1):
            headers.set("Connection", "keep-alive")
        head_bytes = encode_response_head(status, headers)
        if stream is None:
            # One write for head and body: one segment for small responses.
            self._write(head_bytes + response.body if send_body else head_bytes)
        elif send_body:
            self._write(head_bytes)
            if not await self._write_stream(stream, length, request.version):
                return False
        else:
            self._write(head_bytes)
            await _close_stream(stream)
        await self._drain()
        return keep_alive

    async def _write_stream(
        self, stream: AsyncIterable[bytes], length: int | None, version: tuple[int, int]
    ) -> bool:
        """Copy ``stream`` to the socket; False if the body came out wrong."""
        chunked = length is None and version >= (1, 1)
        try:
            await self._copy_stream(stream, length, chunked)
        except (ConnectionError, asyncio.CancelledError):
            raise
        except Exception:
            # The head is out, so no error page is possible: cut the
            # connection so the client sees a truncated message, not a
            # well-formed wrong one.
            log.exception("response stream failed")
            self._abort()
            return False
        finally:
            await _close_stream(stream)
        if chunked:
            self._write(LAST_CHUNK)
        return True

    async def _copy_stream(
        self, stream: AsyncIterable[bytes], length: int | None, chunked: bool
    ) -> None:
        sent = 0
        async for chunk in stream:
            sent += len(chunk)
            if length is not None and sent > length:
                raise ValueError("stream longer than its Content-Length")
            self._write(encode_chunk(chunk) if chunked else chunk)
            await self._drain()
        if length is not None and sent != length:
            raise ValueError("stream shorter than its Content-Length")

    async def _send_error(self, error: HttpError) -> None:
        response = Response.from_error(error)
        headers = self._base_headers(response)
        headers.set("Content-Length", str(len(response.body)))
        headers.set("Connection", "close")
        with contextlib.suppress(ConnectionError):
            self._write(encode_response_head(error.status, headers) + response.body)
            await self._drain()

    def begin_drain(self) -> None:
        """Server is stopping: finish the request in flight, then close.

        An idle keep-alive connection closes right away; a busy one sends
        ``Connection: close`` with its current response, and a WebSocket
        is closed with 1001 (going away).
        """
        ws = self._upgraded
        if ws is not None and ws.open and self._closing_ws is None:
            self._closing_ws = asyncio.get_running_loop().create_task(
                ws.close(1001, "server shutting down")
            )
        self._wakeup.set()

    def _close(self) -> None:
        if self._transport is not None and not self._transport.is_closing():
            self._transport.close()

    def _abort(self) -> None:
        if self._transport is not None:
            self._transport.abort()


def _set_nodelay(transport: asyncio.Transport) -> None:
    """Disable Nagle's algorithm on an accepted TCP socket.

    asyncio does this only for sockets whose ``proto`` is IPPROTO_TCP,
    and sockets accepted from a listener created as ``socket(AF_INET,
    SOCK_STREAM)`` report 0. Without it a response written in two parts
    waits for the client's delayed ACK, adding about 40 ms per request.
    """
    sock = transport.get_extra_info("socket")
    if sock is not None and sock.family in (socket.AF_INET, socket.AF_INET6):
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def _declared_length(headers: Headers) -> int:
    value = headers.get("content-length") or ""
    if not value.isdigit():
        raise ValueError(f"invalid Content-Length {value!r} on a response")
    return int(value)


async def _close_stream(stream: AsyncIterable[bytes]) -> None:
    aclose = getattr(stream, "aclose", None)
    if aclose is not None:
        with contextlib.suppress(Exception):
            await aclose()


class HttpServer:
    """An HTTP/1.1 server running ``handler`` for every request.

    Implements the :class:`shardnet.common.lifecycle.Service` protocol.
    Pass ``sock`` to adopt an already bound socket (SO_REUSEPORT workers).
    """

    def __init__(
        self,
        handler: Handler,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        config: ServerConfig | None = None,
        sock: socket.socket | None = None,
    ) -> None:
        self.handler = handler
        self.host = host
        self.config = config or ServerConfig()
        self.connections: set[HttpConnection] = set()
        self.date = DateCache()
        self._port = port
        self._sock = sock
        self._server: asyncio.Server | None = None
        self.draining = False

    @property
    def port(self) -> int:
        """The bound port (useful after binding port 0)."""
        if self._server is None or not self._server.sockets:
            raise RuntimeError("server is not running")
        port: int = self._server.sockets[0].getsockname()[1]
        return port

    async def start(self) -> None:
        sock = self._sock or bind_tcp(self.host, self._port, reuse_port=False)
        loop = asyncio.get_running_loop()
        self._server = await loop.create_server(lambda: HttpConnection(self), sock=sock)

    async def stop(self, drain: float = 5.0) -> None:
        """Stop accepting, let in-flight requests finish, then close.

        Requests still running after ``drain`` seconds are cancelled and
        their connections reset.
        """
        if self._server is None:
            return
        self.draining = True
        self._server.close()
        conns = list(self.connections)
        for conn in conns:
            conn.begin_drain()
        pending = [conn.closed for conn in conns if not conn.closed.done()]
        if pending:
            _, late = await asyncio.wait(pending, timeout=max(drain, 0.0))
            if late:
                log.warning("drain timed out, resetting %d connection(s)", len(late))
            for conn in conns:
                if not conn.closed.done():
                    conn._abort()
            if late:
                await asyncio.wait(late, timeout=1.0)
        await self._server.wait_closed()
        self._server = None
        self.draining = False
