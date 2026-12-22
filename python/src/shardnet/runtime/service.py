# SPDX-License-Identifier: Apache-2.0
"""A runtime plus the operational pieces every server wants.

:class:`RuntimeService` wraps either runtime mode, the in-process
:class:`~shardnet.runtime.server.Server` or the forking
:class:`~shardnet.runtime.supervisor.Supervisor`, and adds what
``snserver`` does around ``sn_server``: a stats line logged every
``stats_interval`` seconds and once more after the drain. It can also
serve ``/metrics`` with the runtime's counters, connection lifetimes
and, under a supervisor, worker health, plus ``/healthz``, which fails
while any worker process is down.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import Protocol, runtime_checkable

from shardnet.common.log import get_logger

from .exporter import RuntimeExporter
from .metrics import Registry
from .metrics_http import MetricsServer
from .stats import Stats, WorkerReport, aggregate
from .supervisor import Supervisor

__all__ = ["Runtime", "RuntimeService"]

log = get_logger("runtime")


@runtime_checkable
class Runtime(Protocol):
    """What :class:`Server` and :class:`Supervisor` have in common."""

    @property
    def tcp_port(self) -> int: ...

    @property
    def udp_port(self) -> int: ...

    @property
    def nworkers(self) -> int: ...

    async def start(self) -> None: ...

    async def stop(self, drain: float = 0.0) -> None: ...

    async def collect_reports(self) -> list[WorkerReport]: ...


class RuntimeService:
    """``runtime`` with stats logging and an optional metrics endpoint."""

    def __init__(
        self,
        runtime: Runtime,
        *,
        stats_interval: float = 0.0,
        metrics_host: str = "127.0.0.1",
        metrics_port: int | None = None,
        namespace: str = "shardnet",
    ) -> None:
        self.runtime = runtime
        self.registry = Registry()
        self._stats_interval = stats_interval
        self._metrics_host = metrics_host
        self._metrics_port = metrics_port
        self._namespace = namespace
        self._metrics: MetricsServer | None = None
        self._logger: asyncio.Task[None] | None = None
        self._serving = False

    @property
    def tcp_port(self) -> int:
        return self.runtime.tcp_port

    @property
    def udp_port(self) -> int:
        return self.runtime.udp_port

    @property
    def nworkers(self) -> int:
        return self.runtime.nworkers

    @property
    def metrics_port(self) -> int:
        return -1 if self._metrics is None else self._metrics.port

    def healthy(self) -> bool:
        """Serving, and under a supervisor every worker process is up."""
        if not self._serving:
            return False
        runtime = self.runtime
        if isinstance(runtime, Supervisor):
            return all(w.pid is not None for w in runtime.workers())
        return True

    async def stats(self) -> Stats:
        """Counters summed over every worker."""
        return aggregate(r.stats for r in await self.runtime.collect_reports())

    async def start(self) -> None:
        await self.runtime.start()
        try:
            if self._metrics_port is not None:
                await self._start_metrics(self._metrics_port)
        except BaseException:
            await self.runtime.stop(0.0)
            raise
        if self._stats_interval > 0:
            self._logger = asyncio.ensure_future(self._log_periodically())
        self._serving = True

    async def stop(self, drain: float = 0.0) -> None:
        self._serving = False
        if self._logger is not None:
            self._logger.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._logger
            self._logger = None
        if self._metrics is not None:
            await self._metrics.stop()
            self._metrics = None
        await self.runtime.stop(drain)
        _log_stats(await self.stats(), final=True)

    async def _start_metrics(self, port: int) -> None:
        runtime = self.runtime
        workers = runtime.workers if isinstance(runtime, Supervisor) else None
        exporter = RuntimeExporter(
            runtime.collect_reports, workers=workers, namespace=self._namespace
        )
        exporter.install(self.registry)
        self._metrics = MetricsServer(
            self.registry,
            self._metrics_host,
            port,
            refresh=exporter.refresh,
            health=self.healthy,
        )
        await self._metrics.start()
        if isinstance(runtime, Supervisor):
            # Workers forked from now on (restarts) must not keep the
            # metrics listener open.
            for sock in self._metrics.sockets:
                runtime.close_in_child(sock.fileno())

    async def _log_periodically(self) -> None:
        while True:
            await asyncio.sleep(self._stats_interval)
            try:
                _log_stats(await self.stats(), final=False)
            except Exception:
                log.exception("collecting stats failed")


def _log_stats(stats: Stats, *, final: bool) -> None:
    # The text line matches snserver's; JSON logs also get the fields as
    # numbers so a log pipeline need not parse the message.
    log.info(
        "stats: %s", stats.format(), extra={"stats": stats.to_dict(), "final": final}
    )
