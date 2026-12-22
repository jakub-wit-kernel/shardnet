# SPDX-License-Identifier: Apache-2.0
"""The gateway as a service: listeners, health checks and housekeeping.

:class:`GatewayService` implements the
:class:`~shardnet.common.lifecycle.Service` protocol. ``start()`` binds
one :mod:`shardnet.http` server per configured listener, all running
the same :class:`~.proxy.Proxy`, and starts the active health checks
and a housekeeping task that closes expired idle upstream connections.
``stop(drain)`` stops accepting, lets requests in flight finish for up
to ``drain`` seconds, then closes every upstream connection.

The current :class:`~.state.GatewayState` is held in one attribute that
the proxy reads once per request, which is what later lets a reload
swap it atomically.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import Callable

from shardnet.common.log import get_logger
from shardnet.common.netutil import parse_address
from shardnet.http.httpd import HttpServer

from .config import GatewayConfig
from .health import HealthChecker
from .metrics import GatewayMetrics
from .proxy import Proxy, server_config
from .state import GatewayState

__all__ = ["HOUSEKEEPING_INTERVAL", "GatewayService"]

log = get_logger("gateway")

HOUSEKEEPING_INTERVAL = 1.0
"""Seconds between sweeps of expired idle upstream connections."""


class GatewayService:
    """Every listener of the gateway plus its background tasks."""

    def __init__(
        self,
        config: GatewayConfig,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._clock = clock
        self.metrics = GatewayMetrics()
        self._state = self._build(config, generation=1)
        self.proxy = Proxy(self.current, metrics=self.metrics, clock=clock)
        self.listeners = [
            HttpServer(self.proxy, *_bind_address(lc.address), config=server_config(lc))
            for lc in config.listeners
        ]
        self.metrics.watch(self.current, self.connections, clock)
        self._checker: HealthChecker | None = None
        self._housekeeping: asyncio.Task[None] | None = None

    def _build(self, config: GatewayConfig, generation: int) -> GatewayState:
        return GatewayState(
            config,
            generation=generation,
            clock=self._clock,
            on_eject=self.metrics.ejected,
        )

    def current(self) -> GatewayState:
        """The configuration new requests are served with."""
        return self._state

    @property
    def ports(self) -> list[int]:
        """The bound port of every listener, in config order."""
        return [server.port for server in self.listeners]

    def connections(self) -> int:
        """Open client connections across all listeners."""
        return sum(len(server.connections) for server in self.listeners)

    async def start(self) -> None:
        started: list[HttpServer] = []
        try:
            for server in self.listeners:
                await server.start()
                started.append(server)
        except BaseException:
            for server in started:
                await server.stop(0.0)
            raise
        self._checker = HealthChecker(self._state, clock=self._clock)
        self._checker.start()
        self._housekeeping = asyncio.get_running_loop().create_task(self._sweep())
        log.info(
            "gateway listening on %s",
            ", ".join(str(port) for port in self.ports),
        )

    async def stop(self, drain: float) -> None:
        await asyncio.gather(*(server.stop(drain) for server in self.listeners))
        if self._checker is not None:
            await self._checker.stop()
            self._checker = None
        if self._housekeeping is not None:
            self._housekeeping.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._housekeeping
            self._housekeeping = None
        for pool in self._state.pools.values():
            pool.retire()

    async def _sweep(self) -> None:
        while True:
            await asyncio.sleep(HOUSEKEEPING_INTERVAL)
            for pool in self._state.pools.values():
                pool.sweep()


def _bind_address(text: str) -> tuple[str, int]:
    address = parse_address(text)
    return address.host, address.port
