# SPDX-License-Identifier: Apache-2.0
"""A minimal ``/metrics`` HTTP endpoint for Prometheus scrapers.

This deliberately speaks just enough HTTP/1.x for a scraper: one
``GET`` or ``HEAD`` per connection, answered and closed. Besides the
metrics it can answer a health check (``/healthz``: 200 or 503) for load
balancers and orchestrators. It is written
directly on asyncio streams so the runtime does not depend on a full
HTTP stack. Everything a client controls is bounded: the request head
size, the time allowed to send it, and the number of concurrent
connections.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import Awaitable, Callable

from shardnet.common.log import get_logger

from .metrics import CONTENT_TYPE, Registry

__all__ = ["MetricsServer"]

log = get_logger("runtime")

# How long an error response waits for the client to finish sending.
_LINGER = 0.5

_REASONS = {
    200: "OK",
    400: "Bad Request",
    404: "Not Found",
    405: "Method Not Allowed",
    408: "Request Timeout",
    431: "Request Header Fields Too Large",
    500: "Internal Server Error",
    503: "Service Unavailable",
}


class MetricsServer:
    """Serves ``registry`` at ``path``. A ``Service``.

    ``refresh`` runs before each scrape is rendered, for collectors whose
    data must be fetched first (stats from worker processes, say).
    ``health``, if given, is served at ``health_path``.
    """

    def __init__(
        self,
        registry: Registry,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        path: str = "/metrics",
        refresh: Callable[[], Awaitable[None]] | None = None,
        health: Callable[[], bool] | None = None,
        health_path: str = "/healthz",
        read_timeout: float = 5.0,
        max_request: int = 8192,
        max_clients: int = 64,
    ) -> None:
        self.registry = registry
        self.host = host
        self.path = path
        self._want_port = port
        self._refresh = refresh
        self._health = health
        self.health_path = health_path
        self._read_timeout = read_timeout
        self._max_request = max_request
        self._max_clients = max_clients
        self._clients: set[asyncio.Task[None]] = set()
        self._server: asyncio.Server | None = None

    @property
    def port(self) -> int:
        if self._server is None or not self._server.sockets:
            return -1
        port: int = self._server.sockets[0].getsockname()[1]
        return port

    @property
    def sockets(self) -> list[socket.socket]:
        """The listening sockets, while serving."""
        return [] if self._server is None else list(self._server.sockets)

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._accept, self.host, self._want_port, limit=self._max_request
        )
        log.info("metrics on http://%s:%d%s", self.host, self.port, self.path)

    async def stop(self, drain: float = 0.0) -> None:
        if self._server is None:
            return
        self._server.close()
        for task in list(self._clients):
            task.cancel()
        if self._clients:
            await asyncio.gather(*self._clients, return_exceptions=True)
        await self._server.wait_closed()
        self._server = None

    @property
    def active_clients(self) -> int:
        return len(self._clients)

    async def _accept(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        try:
            if task is None or len(self._clients) >= self._max_clients:
                await self._respond(writer, 503, b"too many scrapers\n")
                await self._linger(reader, writer)
                return
            self._clients.add(task)
            if not await self._serve(reader, writer):
                await self._linger(reader, writer)
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            if task is not None:
                self._clients.discard(task)
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()

    async def _linger(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Half-close, then discard input briefly before closing.

        Closing a socket with unread input makes the kernel answer with a
        reset, which can destroy the error response before the client
        reads it. Both the bytes read and the wait are bounded.
        """
        with contextlib.suppress(ConnectionError, TimeoutError, OSError):
            if writer.can_write_eof():
                writer.write_eof()
            await asyncio.wait_for(reader.read(self._max_request), _LINGER)

    async def _serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> bool:
        """Answer one request; False if input may be left unread."""
        try:
            head = await asyncio.wait_for(
                reader.readuntil(b"\r\n\r\n"), self._read_timeout
            )
        except TimeoutError:
            await self._respond(writer, 408, b"request timeout\n")
            return False
        except asyncio.LimitOverrunError:
            await self._respond(writer, 431, b"request head too large\n")
            return False
        except asyncio.IncompleteReadError:
            return True
        status, method, target = self._route(head)
        if status != 200:
            body = f"{_REASONS[status].lower()}\n".encode()
            await self._respond(writer, status, body)
            return False
        head_only = method == "HEAD"
        if target == self.health_path:
            healthy = self._check_health()
            body = b"ok\n" if healthy else b"unhealthy\n"
            await self._respond(
                writer, 200 if healthy else 503, body, head_only=head_only
            )
            return True
        try:
            if self._refresh is not None:
                await self._refresh()
            body = self.registry.render().encode()
        except Exception:
            log.exception("rendering metrics failed")
            await self._respond(writer, 500, b"metrics unavailable\n")
            return True
        await self._respond(
            writer, 200, body, content_type=CONTENT_TYPE, head_only=head_only
        )
        return True

    def _check_health(self) -> bool:
        try:
            return self._health is not None and bool(self._health())
        except Exception:
            log.exception("health check failed")
            return False

    def _route(self, head: bytes) -> tuple[int, str, str]:
        """Status for the request in ``head``, its method and its path."""
        try:
            request_line = head.split(b"\r\n", 1)[0].decode("ascii")
        except UnicodeDecodeError:
            return 400, "", ""
        parts = request_line.split(" ")
        if len(parts) != 3 or not parts[2].startswith("HTTP/1."):
            return 400, "", ""
        method, target, _ = parts
        if method not in ("GET", "HEAD"):
            return 405, method, ""
        path = target.split("?", 1)[0]
        known = (self.path, self.health_path) if self._health else (self.path,)
        if path not in known:
            return 404, method, path
        return 200, method, path

    async def _respond(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        body: bytes,
        *,
        content_type: str = "text/plain; charset=utf-8",
        head_only: bool = False,
    ) -> None:
        headers = [
            f"HTTP/1.1 {status} {_REASONS[status]}",
            f"Content-Type: {content_type}",
            f"Content-Length: {len(body)}",
            "Connection: close",
        ]
        if status == 405:
            headers.append("Allow: GET, HEAD")
        writer.write(("\r\n".join(headers) + "\r\n\r\n").encode("ascii"))
        if not head_only:
            writer.write(body)
        await writer.drain()
