# SPDX-License-Identifier: Apache-2.0
"""Run one workload on the current event loop.

The engine owns ``conns`` connection slots. Each slot connects, hands
its connection to the load model, waits for it to close, and reconnects
with exponential backoff until the run ends; a failed connect counts as
a ``connect`` error. Connections are replaced rather than repaired
because a stream that timed out or carried a malformed reply cannot be
trusted again.

Timeline, on the monotonic clock: the run starts at ``start_ns``
(possibly shared with sibling worker processes), measurement begins
``warmup`` seconds later and lasts ``duration`` seconds. Replies outside
that window are not recorded, as in ``snbench``.

In the closed loop every freed pipeline slot is refilled at once, so
each connection always has ``depth`` requests in flight. In the open
loop a pacer task sends requests as the :class:`Schedule` makes them
due, and freed slots pick up any backlog immediately (see
:mod:`shardnet.bench.schedule` for the coordinated-omission
correction). The schedule starts with the warm-up, so a backlog built
up during the warm-up still counts against the measured latency.
Requests still unsent when the run ends are reported as ``unsent``: a
non-zero count means the target (or the client) could not keep up with
the offered rate, and the true tail is even worse than measured.

With ``ramp`` set, slot ``i`` of ``n`` opens its first connection
``ramp * i / n`` seconds after the start, so a server sees connections
arrive at a steady rate. A ramp longer than the warm-up continues into
the measurement, which the per-second series then shows.

:meth:`Engine.stop` (bound to SIGINT by :func:`run_workload`) ends the
run early; the shortened measurement is reported as usual. A
``progress`` callback, if set, receives each second of the measurement
as it completes, for live output.

A sweeper task expires requests a quarter of the timeout at a time, so
a timeout fires at most 25% late without a timer per request.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import threading
import time
from collections.abc import Callable

from shardnet.common.log import get_logger
from shardnet.common.netutil import format_address

from .conn import Clock, Conn, open_stream
from .schedule import OpenLoop, Schedule
from .series import SlotSummary
from .stats import ErrorKind, Recorder, RecorderSnapshot
from .udp import open_datagram
from .wire import make_codec
from .wire.base import Codec
from .workload import Workload

__all__ = ["Engine", "run_workload"]

log = get_logger("bench")

_BACKOFF_MIN = 0.01
_BACKOFF_MAX = 1.0


class _Slot:
    """One logical connection that is reopened whenever it closes."""

    def __init__(self, engine: Engine, index: int) -> None:
        self.engine = engine
        self.index = index
        self.conn: Conn | None = None
        self.closed = asyncio.Event()

    # ConnListener
    def on_capacity(self, conn: Conn, freed: int) -> None:
        self.engine.on_capacity(conn, freed)

    def on_closed(self, conn: Conn) -> None:
        self.closed.set()

    async def run(self) -> None:
        engine = self.engine
        await engine.sleep_until(engine.ramp_start(self.index))
        backoff = _BACKOFF_MIN
        while not engine.done:
            self.closed.clear()
            try:
                conn = await engine.connect(self)
            except (OSError, TimeoutError) as e:
                engine.connect_failed(e)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _BACKOFF_MAX)
                continue
            backoff = _BACKOFF_MIN
            self.conn = conn
            try:
                engine.on_connected(conn)
                await self.closed.wait()
            finally:
                self.conn = None
                conn.close()


class Engine:
    """Drives one workload's connections in the running event loop."""

    def __init__(
        self,
        workload: Workload,
        *,
        recorder: Recorder | None = None,
        codec: Codec | None = None,
        clock: Clock = time.monotonic_ns,
    ) -> None:
        self.workload = workload
        self.clock = clock
        self.recorder = recorder if recorder is not None else Recorder(clock)
        if codec is None and workload.proto != "udp":
            codec = make_codec(workload)
        self.codec = codec
        self.done = False
        self.last_error = ""
        self._open: set[Conn] = set()  # every live connection, even orphans
        self._start_ns = 0
        self._slots = [_Slot(self, i) for i in range(workload.conns)]
        self._open_loop: OpenLoop | None = None
        self._capacity = asyncio.Event()
        self._stop = asyncio.Event()
        self.interrupted = False
        self.progress: Callable[[SlotSummary], None] | None = None

    @property
    def connections(self) -> list[Conn]:
        """Connections currently open."""
        return list(self._open)

    async def connect(self, slot: _Slot) -> Conn:
        w = self.workload
        if self.codec is None:
            return await open_datagram(
                w.host,
                w.port,
                w.size,
                self.recorder,
                slot,
                loss_timeout=w.udp_loss,
                clock=self.clock,
                registry=self._open,
            )
        return await open_stream(
            w.host,
            w.port,
            self.codec,
            self.recorder,
            slot,
            request_timeout=w.timeout,
            connect_timeout=w.connect_timeout,
            clock=self.clock,
            registry=self._open,
        )

    def connect_failed(self, exc: BaseException) -> None:
        if isinstance(exc, TimeoutError):
            reason = "timed out"
        elif isinstance(exc, OSError) and exc.errno:
            reason = os.strerror(exc.errno)
        else:
            reason = str(exc) or type(exc).__name__
        w = self.workload
        self.last_error = f"connect to {format_address(w.host, w.port)}: {reason}"
        self.recorder.record_error(ErrorKind.CONNECT)

    def on_connected(self, conn: Conn) -> None:
        self.recorder.record_connect()
        self.on_capacity(conn, self.workload.effective_depth)

    def on_capacity(self, conn: Conn, freed: int) -> None:
        if self.done or not conn.alive:
            return
        ol = self._open_loop
        if ol is None:
            conn.send(self.clock(), freed)
            return
        ol.add_capacity(conn, freed)
        ol.dispatch(self.clock())
        self._capacity.set()

    async def _pace(self, ol: OpenLoop) -> None:
        """Send open-loop requests as they fall due."""
        while not self.done:
            now = self.clock()
            ol.dispatch(now)
            if ol.backlog(now):
                # Behind schedule with every slot busy: replies dispatch the
                # backlog themselves, so sleep until one frees a slot.
                self._capacity.clear()
                await self._capacity.wait()
            else:
                await self.sleep_until(ol.next_due_ns())

    def sweep_interval(self) -> float:
        """How often to look for expired requests: a quarter of the timeout."""
        w = self.workload
        limit = w.udp_loss if w.proto == "udp" else w.timeout
        return min(max(limit / 4, 0.001), 0.25)

    async def _sweep(self) -> None:
        interval = self.sweep_interval()
        while not self.done:
            await asyncio.sleep(interval)
            now = self.clock()
            for conn in list(self._open):
                conn.expire(now)

    def ramp_start(self, index: int) -> int:
        """When slot ``index`` first connects: spread evenly over ``ramp``."""
        w = self.workload
        return self._start_ns + int(w.ramp * 1e9 * index / w.conns)

    def stop(self) -> None:
        """End the run early; what was measured so far is still reported."""
        self.interrupted = True
        self._stop.set()

    async def _wait_until(self, at_ns: int) -> bool:
        """Sleep until ``at_ns``; False if :meth:`stop` came first."""
        delay = (at_ns - self.clock()) / 1e9
        if self._stop.is_set():
            return False
        if delay <= 0:
            return True
        try:
            await asyncio.wait_for(self._stop.wait(), delay)
        except TimeoutError:
            return True
        return False

    async def _report_progress(self, progress: Callable[[SlotSummary], None]) -> None:
        """Hand each completed second of the measurement to ``progress``."""
        second = 0
        start = self.recorder.measure_start_ns
        while await self._wait_until(start + (second + 1) * 1_000_000_000):
            progress(self.recorder.series.summary(second))
            second += 1

    async def sleep_until(self, at_ns: int) -> None:
        delay = (at_ns - self.clock()) / 1e9
        if delay > 0:
            await asyncio.sleep(delay)

    async def run(self, start_ns: int | None = None) -> RecorderSnapshot:
        """Run warm-up and measurement; return this worker's totals."""
        w = self.workload
        start = self.clock() if start_ns is None else start_ns
        self._start_ns = start
        measure_at = start + int(w.warmup * 1e9)
        end_at = measure_at + int(w.duration * 1e9)
        if not w.closed_loop:
            slots = w.conns * w.effective_depth
            self._open_loop = OpenLoop(Schedule(w.rate, start), slots)
        tasks = [asyncio.create_task(s.run()) for s in self._slots]
        tasks.append(asyncio.create_task(self._sweep()))
        if self._open_loop is not None:
            tasks.append(asyncio.create_task(self._pace(self._open_loop)))
        try:
            if await self._wait_until(measure_at):
                self.recorder.start_measuring()
                log.info("warm-up done, measuring for %gs", w.duration)
                if self.progress is not None:
                    reporter = self._report_progress(self.progress)
                    tasks.append(asyncio.create_task(reporter))
                await self._wait_until(end_at)
            self.recorder.finish()
        finally:
            self.done = True
            for conn in list(self._open):
                conn.close()
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError):
                    await task
        if self.recorder.elapsed_s >= 1:
            self.recorder.series.truncate(int(self.recorder.elapsed_s))
        snap = self.recorder.snapshot()
        snap.last_error = self.last_error
        if self._open_loop is not None and self.recorder.measure_end_ns:
            snap.unsent = self._open_loop.backlog(self.recorder.measure_end_ns)
        return snap


def run_workload(
    workload: Workload,
    *,
    start_ns: int | None = None,
    engine_factory: Callable[[Workload], Engine] = Engine,
    stop_on_sigint: bool = True,
    progress: Callable[[SlotSummary], None] | None = None,
) -> RecorderSnapshot:
    """Run ``workload`` in a fresh event loop (one worker process).

    With ``stop_on_sigint``, Ctrl-C ends the run early and the partial
    results are returned, as ``wrk`` does, instead of losing them all.
    ``progress`` receives a summary of every completed second.
    """

    async def main() -> RecorderSnapshot:
        engine = engine_factory(workload)
        engine.progress = progress
        loop = asyncio.get_running_loop()
        handled = False
        if stop_on_sigint and threading.current_thread() is threading.main_thread():
            loop.add_signal_handler(signal.SIGINT, engine.stop)
            handled = True
        try:
            snap = await engine.run(start_ns)
        finally:
            if handled:
                loop.remove_signal_handler(signal.SIGINT)
        snap.interrupted = engine.interrupted
        return snap

    return asyncio.run(main())
