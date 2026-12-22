# SPDX-License-Identifier: Apache-2.0
"""The gateway as a service: listeners, health checks and housekeeping.

:class:`GatewayService` implements the
:class:`~shardnet.common.lifecycle.Service` protocol. ``start()`` binds
one :mod:`shardnet.http` server per configured listener, all running
the same :class:`~.proxy.Proxy`, plus the admin API (:mod:`.admin`) on
its own port, and starts the active health checks and a housekeeping
task that closes expired idle upstream connections. ``stop(drain)``
stops accepting, lets requests in flight finish for up to ``drain``
seconds, then closes every upstream connection. The admin API stays up
until the listeners have drained so ``/healthz`` can report it.

Reloading (:meth:`GatewayService.reload`) builds a complete new
:class:`~.state.GatewayState` from the config file first; only if that
succeeds is it swapped in, by assigning one attribute that the proxy
reads once per request. Requests already running finish on the state
they started with, health and limiter state carries over for what did
not change, and a config that fails to load or validate leaves the
running one untouched. Listener addresses cannot change without a
restart; their timeouts and limits apply to new client connections.
With ``reload_on_sighup`` the service reloads on SIGHUP, the usual
contract for long-running daemons.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from shardnet.common.errors import ConfigError
from shardnet.common.log import get_logger
from shardnet.common.netutil import parse_address
from shardnet.http.httpd import HttpServer

from .admin import admin_router
from .config import GatewayConfig, load_config
from .health import HealthChecker
from .metrics import GatewayMetrics
from .proxy import Proxy, server_config
from .state import GatewayState

__all__ = ["HOUSEKEEPING_INTERVAL", "GatewayService", "ReloadResult"]

log = get_logger("gateway")

HOUSEKEEPING_INTERVAL = 1.0
"""Seconds between sweeps of expired idle upstream connections."""


@dataclass(frozen=True)
class ReloadResult:
    """What a reload did: the generation now active, or why it failed."""

    ok: bool
    generation: int
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {"ok": self.ok, "generation": self.generation, "error": self.error}


class GatewayService:
    """Every listener of the gateway plus its background tasks."""

    def __init__(
        self,
        config: GatewayConfig,
        *,
        config_path: str | os.PathLike[str] | None = None,
        reload_on_sighup: bool = False,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.clock = clock
        self.config_path = config_path
        self.reload_on_sighup = reload_on_sighup
        self._sighup = False
        # Strong references: the loop keeps only weak ones to tasks.
        self._reloads: set[asyncio.Task[ReloadResult]] = set()
        self._reload_lock = asyncio.Lock()
        self.metrics = GatewayMetrics()
        self._state = self._build(config, generation=1)
        self.proxy = Proxy(self.current, metrics=self.metrics, clock=clock)
        self.listeners = [
            HttpServer(self.proxy, *_bind_address(lc.address), config=server_config(lc))
            for lc in config.listeners
        ]
        self.admin = (
            HttpServer(admin_router(self), *_bind_address(config.admin.address))
            if config.admin.enabled
            else None
        )
        self.draining = False
        self._ports: list[int] = []
        self.metrics.watch(self.current, self.connections, clock)
        self._checker: HealthChecker | None = None
        self._housekeeping: asyncio.Task[None] | None = None

    def _build(
        self,
        config: GatewayConfig,
        generation: int,
        previous: GatewayState | None = None,
    ) -> GatewayState:
        return GatewayState(
            config,
            generation=generation,
            clock=self.clock,
            on_eject=self.metrics.ejected,
            previous=previous,
        )

    def current(self) -> GatewayState:
        """The configuration new requests are served with."""
        return self._state

    @property
    def ports(self) -> list[int]:
        """The bound port of every listener, in config order.

        Remembered at start so ``/status`` can still answer while the
        listeners are already closed during a drain.
        """
        if not self._ports:
            raise RuntimeError("the gateway is not running")
        return list(self._ports)

    @property
    def admin_port(self) -> int | None:
        """The admin API's bound port, or None when it is disabled."""
        return None if self.admin is None else self.admin.port

    def connections(self) -> int:
        """Open client connections across all listeners."""
        return sum(len(server.connections) for server in self.listeners)

    async def start(self) -> None:
        started: list[HttpServer] = []
        servers = [*self.listeners, *([self.admin] if self.admin else [])]
        try:
            for server in servers:
                await server.start()
                started.append(server)
        except BaseException:
            for server in started:
                await server.stop(0.0)
            raise
        self._ports = [server.port for server in self.listeners]
        self._checker = HealthChecker(self._state, clock=self.clock)
        self._checker.start()
        loop = asyncio.get_running_loop()
        self._housekeeping = loop.create_task(self._sweep())
        if self.reload_on_sighup:
            try:
                loop.add_signal_handler(signal.SIGHUP, self._on_sighup)
                self._sighup = True
            except (NotImplementedError, RuntimeError, ValueError, AttributeError):
                # Not the main thread or no SIGHUP on this platform; the
                # admin API's /reload still works.
                log.warning("SIGHUP reload is not available here")
        log.info(
            "gateway listening on %s, admin on %s",
            ", ".join(str(port) for port in self.ports),
            self.admin_port,
        )

    def _on_sighup(self) -> None:
        log.info("received SIGHUP, reloading %s", self.config_path)
        task = asyncio.get_running_loop().create_task(self.reload())
        self._reloads.add(task)
        task.add_done_callback(self._reloads.discard)

    async def stop(self, drain: float) -> None:
        self.draining = True
        if self._sighup:
            asyncio.get_running_loop().remove_signal_handler(signal.SIGHUP)
            self._sighup = False
        for task in list(self._reloads):
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await asyncio.gather(*(server.stop(drain) for server in self.listeners))
        if self.admin is not None:
            await self.admin.stop(1.0)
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

    async def reload(self, config: GatewayConfig | None = None) -> ReloadResult:
        """Load the config file (or use ``config``) and switch to it."""
        async with self._reload_lock:
            old = self._state
            try:
                # Reading the file off the loop keeps slow disks from
                # stalling requests that are being served meanwhile.
                config = config or await asyncio.to_thread(self._load)
                new = self._build(config, old.generation + 1, previous=old)
            except (OSError, ValueError) as e:
                # ConfigError is a ValueError; OSError covers unreadable files.
                log.warning(
                    "reload failed, keeping generation %d: %s", old.generation, e
                )
                self.metrics.reloads.labels("error").inc()
                return ReloadResult(False, old.generation, str(e))
            self._apply_listeners(config)
            self._state = new
            if self._checker is not None:
                await self._checker.stop()
                self._checker = HealthChecker(new, clock=self.clock)
                self._checker.start()
            retired = old.retire(new)
            self.metrics.reloads.labels("ok").inc()
            log.info(
                "reloaded config: generation %d, %d route(s), %d pool(s) retired",
                new.generation,
                len(new.routes),
                retired,
            )
            return ReloadResult(True, new.generation)

    def _load(self) -> GatewayConfig:
        if self.config_path is None:
            raise ConfigError("config", "no config file to reload from")
        return load_config(self.config_path)

    def _apply_listeners(self, config: GatewayConfig) -> None:
        """New listener settings for new connections; addresses stay put."""
        old = self._state.config
        if old.admin != config.admin:
            log.warning("admin settings changed; restart the gateway to apply")
        current = [lc.address for lc in old.listeners]
        wanted = [lc.address for lc in config.listeners]
        if current != wanted:
            log.warning("listener addresses changed; restart the gateway to apply")
            return
        for server, lc in zip(self.listeners, config.listeners, strict=True):
            server.config = server_config(lc)

    async def _sweep(self) -> None:
        while True:
            await asyncio.sleep(HOUSEKEEPING_INTERVAL)
            for pool in self._state.pools.values():
                pool.sweep()


def _bind_address(text: str) -> tuple[str, int]:
    address = parse_address(text)
    return address.host, address.port
