# SPDX-License-Identifier: Apache-2.0
"""In-process mode: every worker as a set of tasks on one event loop.

This is the embedding and testing counterpart of the forking
:class:`~shardnet.runtime.supervisor.Supervisor`. Each worker still binds
its own ``SO_REUSEPORT`` sockets, so connections spread across workers
exactly as they do across processes; they just share one thread. With
``workers=1`` it is simply a single-worker server.

Each worker starts inside its own task with its own logging tag, and
asyncio copies that context into every callback the worker's sockets
register, so log lines from connection callbacks carry the right
``[wN]`` tag.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable

from shardnet.common.log import get_logger, set_worker_tag

from .config import RuntimeConfig
from .handler import HandlerSpec, resolve_handler
from .stats import Stats, WorkerReport, aggregate
from .worker import Worker

__all__ = ["Server"]

log = get_logger("runtime")


class Server:
    """``config.workers`` workers on the running loop. A ``Service``."""

    def __init__(
        self,
        handler: HandlerSpec,
        config: RuntimeConfig,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config
        self._handler = handler
        self._clock = clock
        self._workers: list[Worker] = []
        self._started = False

    @property
    def workers(self) -> list[Worker]:
        return list(self._workers)

    @property
    def nworkers(self) -> int:
        return self.config.workers

    @property
    def tcp_port(self) -> int:
        return self._workers[0].tcp_port if self._workers else -1

    @property
    def udp_port(self) -> int:
        return self._workers[0].udp_port if self._workers else -1

    async def start(self) -> None:
        """Start every worker; on failure, stop the ones already running."""
        if self._started:
            raise RuntimeError("server already started")
        self._started = True
        try:
            # Worker 0 binds first; with port 0 it picks the port the rest
            # then share, as in sn_server_create().
            await self._start_worker(0, None, None)
            tcp, udp = self.tcp_port, self.udp_port
            for index in range(1, self.config.workers):
                await self._start_worker(index, tcp, udp)
        except BaseException:
            await self.stop(0.0)
            raise
        log.info(
            "started %d workers, tcp port %d, udp port %d",
            len(self._workers),
            self.tcp_port,
            self.udp_port,
        )

    async def stop(self, drain: float = 0.0) -> None:
        """Drain every worker concurrently. Idempotent."""
        await asyncio.gather(*(w.stop(drain) for w in self._workers))

    def stats(self, worker: int | None = None) -> Stats:
        """Counters summed over all workers, or for one worker."""
        if worker is not None:
            return self._workers[worker].stats()
        return aggregate(w.stats() for w in self._workers)

    async def collect_stats(self) -> list[Stats]:
        """Per-worker snapshots, in worker order."""
        return [w.stats() for w in self._workers]

    async def collect_reports(self) -> list[WorkerReport]:
        """Per-worker stats and connection lifetimes, in worker order."""
        return [w.report() for w in self._workers]

    async def _start_worker(self, index: int, tcp: int | None, udp: int | None) -> None:
        worker = Worker(
            index,
            resolve_handler(self._handler, index),
            self.config,
            tcp_port=tcp,
            udp_port=udp,
            clock=self._clock,
        )
        self._workers.append(worker)

        async def tagged() -> None:
            set_worker_tag(f"w{index}")
            await worker.start()

        await asyncio.create_task(tagged())
