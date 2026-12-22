# SPDX-License-Identifier: Apache-2.0
"""A worker: one event loop's share of the server.

Like a C worker thread, a :class:`Worker` binds its own ``SO_REUSEPORT``
listening socket (and UDP socket), so the kernel spreads connections
across workers without a shared accept queue, and it owns every
connection it accepts for that connection's whole life. A worker never
talks to another worker; the only thing that leaves it is a
:class:`~shardnet.runtime.stats.Stats` snapshot.

Workers run as tasks in one process (:class:`~shardnet.runtime.server.Server`)
or one per forked process (:class:`~shardnet.runtime.supervisor.Supervisor`).
"""

from __future__ import annotations

import asyncio
import socket
import time
from collections.abc import Callable

from shardnet.common.errors import ConfigError
from shardnet.common.log import get_logger
from shardnet.common.netutil import bind_tcp, bind_udp

from .config import RuntimeConfig
from .connection import Connection
from .handler import Handler, overrides
from .shard import Shard
from .stats import Stats, WorkerReport
from .udp import DatagramEndpoint

__all__ = ["Worker"]

log = get_logger("runtime")


class Worker:
    """Serves one shard of the configured ports on the running loop.

    ``tcp_port`` / ``udp_port`` override the configured ports. The first
    worker binds the configured ones (port 0 picks a free port); the rest
    are given the port it chose so they all join one reuseport group.
    """

    def __init__(
        self,
        index: int,
        handler: Handler,
        config: RuntimeConfig,
        *,
        tcp_port: int | None = None,
        udp_port: int | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if config.tcp_enabled and not overrides(handler, "on_data"):
            raise ConfigError("handler", "TCP is enabled but on_data is missing")
        if config.udp_enabled and not overrides(handler, "on_datagram"):
            raise ConfigError("handler", "UDP is enabled but on_datagram is missing")
        self.index = index
        self.config = config
        self.shard = Shard(index, handler, config, clock=clock)
        self._want_tcp = config.tcp_port if tcp_port is None else tcp_port
        self._want_udp = config.udp_port if udp_port is None else udp_port
        self._tcp_port = -1
        self._udp_port = -1
        self._server: asyncio.Server | None = None
        self._udp: DatagramEndpoint | None = None
        self._started = False
        self._stopping: asyncio.Future[None] | None = None

    def __repr__(self) -> str:
        return f"<Worker {self.index} tcp={self._tcp_port} udp={self._udp_port}>"

    @property
    def tcp_port(self) -> int:
        """The bound TCP port, or -1 when TCP is disabled or not started."""
        return self._tcp_port

    @property
    def udp_port(self) -> int:
        """The bound UDP port, or -1 when UDP is disabled or not started."""
        return self._udp_port

    @property
    def udp(self) -> DatagramEndpoint | None:
        """The UDP endpoint, for sending datagrams outside on_datagram."""
        return self._udp

    @property
    def handler(self) -> Handler:
        return self.shard.handler

    def connections(self) -> list[Connection]:
        """Live connections, least recently active first."""
        return list(self.shard.live)

    def stats(self) -> Stats:
        return self.shard.snapshot()

    def report(self) -> WorkerReport:
        """Stats plus the connection lifetime histogram."""
        return self.shard.report()

    async def start(self) -> None:
        """Bind the sockets and begin serving. Call once."""
        if self._started:
            raise RuntimeError("worker already started")
        self._started = True
        loop = asyncio.get_running_loop()
        try:
            if self._want_tcp >= 0:
                await self._start_tcp(loop)
            if self._want_udp >= 0:
                await self._start_udp(loop)
        except BaseException:
            await self._close_sockets()
            raise
        self.shard.start_timers(loop)
        log.debug(
            "worker %d serving tcp=%d udp=%d",
            self.index,
            self._tcp_port,
            self._udp_port,
        )

    async def stop(self, drain: float = 0.0) -> None:
        """Graceful stop, like ``sn_server_stop``.

        Stop accepting (connections still in this worker's accept queue
        are reset), close the UDP socket, then let the handler's
        ``on_shutdown`` close every connection, which by default happens
        once its queued output is flushed. Whatever is still open after
        ``drain`` seconds is closed forcibly. Idempotent; concurrent
        callers all wait for the same stop.
        """
        if self._stopping is None:
            self._stopping = asyncio.ensure_future(self._stop(max(0.0, drain)))
        await asyncio.shield(self._stopping)

    async def _stop(self, drain: float) -> None:
        shard = self.shard
        shard.draining = True
        await self._close_sockets()
        for conn in list(shard.live):
            try:
                shard.handler.on_shutdown(conn)
            except Exception:
                log.exception("on_shutdown failed for conn %x", conn.id)
                conn.abort()
        if shard.live:
            log.info("draining: %d connections left", len(shard.live))
            try:
                await asyncio.wait_for(shard.wait_empty(), drain)
            except TimeoutError:
                n = shard.force_close_all("drain timeout")
                log.warning("drain timeout: forcing %d connections closed", n)
        shard.stop_timers()
        await self._wait_server_closed()

    async def _start_tcp(self, loop: asyncio.AbstractEventLoop) -> None:
        cfg = self.config
        sock = bind_tcp(cfg.host, self._want_tcp, backlog=cfg.backlog)
        try:
            # create_server() calls listen() again with its own backlog
            # (100 by default), which would override ours.
            self._server = await loop.create_server(
                self._new_connection, sock=sock, backlog=cfg.backlog
            )
        except BaseException:
            sock.close()
            raise
        self._tcp_port = _port_of(sock)

    async def _start_udp(self, loop: asyncio.AbstractEventLoop) -> None:
        sock = bind_udp(self.config.host, self._want_udp)
        endpoint = DatagramEndpoint(self.shard)
        try:
            await loop.create_datagram_endpoint(lambda: endpoint, sock=sock)
        except BaseException:
            sock.close()
            raise
        self._udp = endpoint
        self._udp_port = _port_of(sock)

    def _new_connection(self) -> Connection:
        return Connection(self.shard)

    async def _close_sockets(self) -> None:
        if self._server is not None:
            self._server.close()
        if self._udp is not None:
            udp, self._udp = self._udp, None
            udp.close()
            await udp.wait_closed()

    async def _wait_server_closed(self) -> None:
        if self._server is not None:
            # On 3.12+ this also waits for every transport to be released.
            await self._server.wait_closed()
            self._server = None


def _port_of(sock: socket.socket) -> int:
    port: int = sock.getsockname()[1]
    return port
