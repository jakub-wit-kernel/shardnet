# SPDX-License-Identifier: Apache-2.0
"""Multi-process mode: a supervisor forking one process per worker.

Python runs one thread of Python at a time, so where the C engine uses a
thread per worker, the runtime uses a process per worker. Each process
binds its own ``SO_REUSEPORT`` sockets and the kernel balances between
them exactly as between C worker threads.

The supervisor:

- forks worker 0 first and learns the ports it bound (port 0 picks one),
  then forks the rest onto the same ports, like ``sn_server_create``;
- talks to each worker over a socketpair carrying JSON lines
  (:mod:`~shardnet.runtime.control`): readiness, stats on request and
  pushed every ``report_interval`` seconds, stop;
- watches each child through a pidfd, so a crash is noticed at once
  without SIGCHLD handlers or asyncio's deprecated child watchers;
- restarts crashed workers after an exponential backoff, and gives a
  slot up once it crashes more than ``max_restarts`` times within
  ``window`` seconds (a crash loop); when every slot has given up,
  :meth:`Supervisor.wait_failed` returns;
- optionally pins worker ``i`` to the ``i``-th allowed CPU;
- recycles workers on request (:meth:`Supervisor.recycle`): each slot
  gets a fresh process, which joins the reuseport group before the old
  one drains, so the port is never without a listener (connections
  queued at the old process when it stops listening are still reset,
  as on SIGTERM, unless ``net.ipv4.tcp_migrate_req`` is enabled);
- stops gracefully: every worker drains for ``drain`` seconds and then
  force-closes its connections itself; a worker still alive
  ``kill_grace`` seconds after that is killed.

Fork safety: the fork happens inside the supervisor's running loop, so
the child never touches that loop; :func:`~shardnet.runtime.process.reset_after_fork`
scrubs what it inherited and the worker builds a new loop afterwards.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import os
import signal
import socket
import sys
import time
from collections import deque

from shardnet.common.errors import ConfigError, ProtocolError, ShardnetError
from shardnet.common.log import get_logger

from .config import RuntimeConfig
from .control import ControlChannel
from .handler import HandlerSpec
from .process import pin_to_cpu, reset_after_fork, run_worker_process
from .stats import Stats, WorkerReport, aggregate

__all__ = ["RestartPolicy", "Supervisor", "WorkerInfo", "WorkerStartError"]

log = get_logger("runtime")

# How often to poll for exits where pidfds are unavailable (old kernels,
# restrictive seccomp profiles).
_POLL_INTERVAL = 0.05
# How long an exited worker's last messages may take to be read.
_CHANNEL_DRAIN = 1.0


class WorkerStartError(ShardnetError):
    """A worker process died or hung before reporting ready."""


@dataclasses.dataclass(frozen=True, slots=True)
class RestartPolicy:
    """When and how fast crashed workers come back."""

    backoff_initial: float = 0.1
    backoff_max: float = 5.0
    max_restarts: int = 5
    """Crashes tolerated within ``window`` before a slot is given up."""
    window: float = 60.0

    def __post_init__(self) -> None:
        if self.backoff_initial < 0 or self.backoff_max < self.backoff_initial:
            raise ConfigError("restart", "need 0 <= backoff_initial <= backoff_max")
        if self.max_restarts < 0 or self.window <= 0:
            raise ConfigError("restart", "need max_restarts >= 0 and window > 0")

    def delay(self, recent_crashes: int) -> float:
        """Backoff before the restart that follows ``recent_crashes``."""
        if recent_crashes <= 0:
            return 0.0
        return min(self.backoff_max, self.backoff_initial * 2 ** (recent_crashes - 1))


@dataclasses.dataclass(frozen=True, slots=True)
class WorkerInfo:
    """What the supervisor knows about one worker slot."""

    index: int
    pid: int | None
    restarts: int
    given_up: bool


class _Slot:
    """One worker position and its current process, if any."""

    def __init__(self, index: int, loop: asyncio.AbstractEventLoop) -> None:
        self.index = index
        self.loop = loop
        self.pid: int | None = None
        self.sock: socket.socket | None = None
        self.channel: ControlChannel | None = None
        self.pidfd: int | None = None
        self.reader: asyncio.Task[None] | None = None
        self.poller: asyncio.TimerHandle | None = None
        self.finishing: asyncio.Task[None] | None = None
        self.restart: asyncio.Task[None] | None = None
        self.ready: asyncio.Future[dict[str, object]] = loop.create_future()
        self.exited: asyncio.Future[int] = loop.create_future()
        self.pending: dict[int, asyncio.Future[None]] = {}
        self.last = WorkerReport()
        """The current process's latest report."""
        self.retired = WorkerReport()
        """Counters and lifetimes of the slot's dead processes."""
        self.crashes: deque[float] = deque()
        self.restarts = 0
        self.given_up = False
        self.successor: _Slot | None = None
        """Set when recycling replaced this process; its totals move there."""

    @property
    def alive(self) -> bool:
        return self.pid is not None

    def info(self) -> WorkerInfo:
        return WorkerInfo(self.index, self.pid, self.restarts, self.given_up)


class Supervisor:
    """Forks and tends ``config.workers`` worker processes. A ``Service``."""

    def __init__(
        self,
        handler: HandlerSpec,
        config: RuntimeConfig,
        *,
        drain: float = 5.0,
        restart: RestartPolicy | None = None,
        start_timeout: float = 10.0,
        kill_grace: float = 2.0,
        report_interval: float = 1.0,
        pin_cpus: bool = False,
    ) -> None:
        self.config = config
        self.restart_policy = restart if restart is not None else RestartPolicy()
        self._handler = handler
        self._drain = drain
        self._start_timeout = start_timeout
        self._kill_grace = kill_grace
        self._report_interval = report_interval
        self._pin_cpus = pin_cpus
        self._slots: list[_Slot] = []
        self._retiring: list[_Slot] = []
        self._recycling = asyncio.Lock()
        self._ports: tuple[int | None, int | None] = (None, None)
        self._close_in_child: list[socket.socket | int] = []
        self._seq = 0
        self._running = False
        self._stopping = False
        self._stop_task: asyncio.Future[None] | None = None
        self._failed: asyncio.Event | None = None

    # ---- introspection -----------------------------------------------------

    @property
    def nworkers(self) -> int:
        return self.config.workers

    @property
    def tcp_port(self) -> int:
        port = self._ports[0]
        return -1 if port is None else port

    @property
    def udp_port(self) -> int:
        port = self._ports[1]
        return -1 if port is None else port

    def workers(self) -> list[WorkerInfo]:
        return [slot.info() for slot in self._slots]

    def close_in_child(self, resource: socket.socket | int) -> None:
        """Have every forked worker close ``resource`` (a listener, say).

        Children inherit all of the supervisor's descriptors; a listening
        socket kept open by a worker would outlive the supervisor's own
        close of it.
        """
        self._close_in_child.append(resource)

    # ---- lifecycle -----------------------------------------------------------

    async def start(self) -> None:
        """Fork every worker and wait until all of them are serving."""
        if self._slots:
            raise RuntimeError("supervisor already started")
        loop = asyncio.get_running_loop()
        self._failed = asyncio.Event()
        self._slots = [_Slot(i, loop) for i in range(self.config.workers)]
        try:
            first = self._slots[0]
            await self._spawn(first)
            ready = await self._await_ready(first)
            self._ports = (_port(ready, "tcp_port"), _port(ready, "udp_port"))
            rest = self._slots[1:]
            for slot in rest:
                await self._spawn(slot)
            await asyncio.gather(*(self._await_ready(slot) for slot in rest))
        except BaseException:
            await self.stop(0.0)
            raise
        self._running = True
        log.info(
            "started %d worker processes, tcp port %d, udp port %d",
            len(self._slots),
            self.tcp_port,
            self.udp_port,
        )

    async def stop(self, drain: float = 0.0) -> None:
        """Drain every worker, then kill stragglers. Idempotent."""
        if self._stop_task is None:
            self._stop_task = asyncio.ensure_future(self._stop(max(0.0, drain)))
        await asyncio.shield(self._stop_task)

    async def wait_failed(self) -> None:
        """Return once every worker slot has been given up as crash-looping."""
        if self._failed is None:
            raise RuntimeError("supervisor not started")
        await self._failed.wait()

    # ---- stats ---------------------------------------------------------------

    async def collect_reports(self, within: float = 1.0) -> list[WorkerReport]:
        """Fresh per-worker reports, in worker order.

        Each slot's report includes the counters and lifetimes of its dead
        incarnations. A worker that does not answer within ``within``
        seconds is represented by its last report.
        """
        waits: list[asyncio.Future[None]] = []
        for slot in (*self._slots, *self._retiring):
            if slot.channel is None or not slot.ready.done():
                continue
            self._seq += 1
            fut: asyncio.Future[None] = slot.loop.create_future()
            try:
                slot.channel.send_nowait({"op": "stats", "seq": self._seq})
            except (ConnectionError, RuntimeError):
                continue
            slot.pending[self._seq] = fut
            waits.append(fut)
        if waits:
            await asyncio.wait(waits, timeout=within)
        reports = []
        for slot in (*self._slots, *self._retiring):
            for seq in [n for n, f in slot.pending.items() if f in waits]:
                del slot.pending[seq]
        for slot in self._slots:
            report = slot.retired + slot.last
            # A process being recycled still serves its old connections.
            for old in self._retiring:
                if old.successor is slot:
                    report = report + old.retired + old.last
            reports.append(report)
        return reports

    async def collect_stats(self, within: float = 1.0) -> list[Stats]:
        """Per-worker stats from :meth:`collect_reports`."""
        return [report.stats for report in await self.collect_reports(within)]

    async def stats(self) -> Stats:
        """Aggregate of :meth:`collect_stats`."""
        return aggregate(await self.collect_stats())

    # ---- process management -----------------------------------------------

    async def _spawn(self, slot: _Slot) -> None:
        parent_sock, child_sock = socket.socketpair()
        inherited: list[socket.socket | int] = [parent_sock, *self._close_in_child]
        for other in (*self._slots, *self._retiring):
            if other.sock is not None:
                inherited.append(other.sock)
            if other.pidfd is not None:
                inherited.append(other.pidfd)
        tcp, udp = self._ports
        # Buffered output would otherwise be written twice: once by us and
        # once by the child the first time it flushes.
        sys.stdout.flush()
        sys.stderr.flush()
        pid = os.fork()
        if pid == 0:  # pragma: no cover - runs in the child, which _exits
            code = 1
            try:
                reset_after_fork(inherited)
                if self._pin_cpus:
                    pin_to_cpu(slot.index)
                code = run_worker_process(
                    slot.index,
                    self._handler,
                    self.config,
                    child_sock,
                    tcp_port=tcp,
                    udp_port=udp,
                    default_drain=self._drain,
                    report_interval=self._report_interval,
                )
            finally:
                os._exit(code)
        child_sock.close()
        slot.pid = pid
        slot.sock = parent_sock
        slot.ready = slot.loop.create_future()
        slot.exited = slot.loop.create_future()
        log.info("worker %d started, pid %d", slot.index, pid)
        self._watch_exit(slot, pid)
        slot.channel = await ControlChannel.open(parent_sock)
        slot.reader = asyncio.ensure_future(self._read(slot, slot.channel))

    async def _await_ready(self, slot: _Slot) -> dict[str, object]:
        try:
            return await asyncio.wait_for(
                asyncio.shield(slot.ready), self._start_timeout
            )
        except TimeoutError:
            pid = slot.pid
            if pid is not None:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
            raise WorkerStartError(
                f"worker {slot.index} not ready after {self._start_timeout:.1f} s"
            ) from None

    def _watch_exit(self, slot: _Slot, pid: int) -> None:
        try:
            pidfd = os.pidfd_open(pid)
        except (AttributeError, OSError):
            self._poll_exit(slot, pid)
            return
        slot.pidfd = pidfd
        slot.loop.add_reader(pidfd, self._on_pidfd, slot, pid)

    def _on_pidfd(self, slot: _Slot, pid: int) -> None:
        if slot.pidfd is not None:
            slot.loop.remove_reader(slot.pidfd)
            os.close(slot.pidfd)
            slot.pidfd = None
        # The pidfd is readable only once the child has exited, so this
        # does not block.
        _, status = os.waitpid(pid, 0)
        self._exited(slot, pid, os.waitstatus_to_exitcode(status))

    def _poll_exit(self, slot: _Slot, pid: int) -> None:
        slot.poller = None
        code = _try_reap(pid)
        if code is None:
            slot.poller = slot.loop.call_later(
                _POLL_INTERVAL, self._poll_exit, slot, pid
            )
            return
        self._exited(slot, pid, code)

    def _exited(self, slot: _Slot, pid: int, code: int) -> None:
        slot.finishing = asyncio.ensure_future(self._finish(slot, pid, code))

    async def _finish(self, slot: _Slot, pid: int, code: int) -> None:
        # The exit can be seen before the worker's last messages (its final
        # report, say) have been read. Read to EOF first, or that report
        # would land after the incarnation was retired and count twice.
        if slot.reader is not None:
            with contextlib.suppress(TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(asyncio.shield(slot.reader), _CHANNEL_DRAIN)
        self._reaped(slot, pid, code)

    def _reaped(self, slot: _Slot, pid: int, code: int) -> None:
        slot.pid = None
        slot.retired = slot.retired + slot.last.retire()
        slot.last = WorkerReport()
        self._close_channel(slot)
        if not slot.ready.done():
            slot.ready.set_exception(
                WorkerStartError(f"worker {slot.index} exited with {_describe(code)}")
            )
            # Mark it retrieved: start() may have given up waiting already.
            slot.ready.exception()
        if not slot.exited.done():
            slot.exited.set_result(code)
        if slot.successor is not None:
            slot.successor.retired = slot.successor.retired + slot.retired
            slot.retired = WorkerReport()
        if self._stopping or not self._running or slot not in self._slots:
            log.info(
                "worker %d (pid %d) exited with %s", slot.index, pid, _describe(code)
            )
            return
        self._crashed(slot, pid, code)

    def _crashed(self, slot: _Slot, pid: int, code: int) -> None:
        policy = self.restart_policy
        now = time.monotonic()
        slot.crashes.append(now)
        while slot.crashes and now - slot.crashes[0] > policy.window:
            slot.crashes.popleft()
        if len(slot.crashes) > policy.max_restarts:
            slot.given_up = True
            log.error(
                "worker %d (pid %d) exited with %s; crash-looping (%d exits in "
                "%.0f s), giving up",
                slot.index,
                pid,
                _describe(code),
                len(slot.crashes),
                policy.window,
            )
            if self._failed is not None and all(s.given_up for s in self._slots):
                self._failed.set()
            return
        delay = policy.delay(len(slot.crashes))
        log.warning(
            "worker %d (pid %d) exited with %s; restarting in %.2f s",
            slot.index,
            pid,
            _describe(code),
            delay,
        )
        slot.restart = asyncio.ensure_future(self._restart(slot, delay))

    async def _restart(self, slot: _Slot, delay: float) -> None:
        await asyncio.sleep(delay)
        if self._stopping:
            return
        await self._spawn(slot)
        slot.restarts += 1
        try:
            await self._await_ready(slot)
        except WorkerStartError as e:
            # Its exit (or our kill on timeout) is handled by the watcher,
            # which counts the crash and schedules the next attempt.
            log.warning("%s", e)

    async def _read(self, slot: _Slot, channel: ControlChannel) -> None:
        while True:
            problem = None
            try:
                msg = await channel.recv()
            except ProtocolError as e:
                msg, problem = None, str(e)
            if problem is not None:
                log.error(
                    "worker %d sent garbage (%s); killing it", slot.index, problem
                )
                if slot.pid is not None:
                    with contextlib.suppress(ProcessLookupError):
                        os.kill(slot.pid, signal.SIGKILL)
            if msg is None:
                return
            self._dispatch(slot, msg)

    def _dispatch(self, slot: _Slot, msg: dict[str, object]) -> None:
        op = msg["op"]
        try:
            if op == "ready":
                if not slot.ready.done():
                    slot.ready.set_result(msg)
            elif op == "stats":
                slot.last = WorkerReport.from_dict(msg)
                seq = msg.get("seq")
                if seq is not None:
                    fut = slot.pending.pop(_int(seq), None)
                    if fut is not None and not fut.done():
                        fut.set_result(None)
            elif op == "stopped":
                slot.last = WorkerReport.from_dict(msg)
            else:
                log.warning("worker %d: unknown op %r", slot.index, op)
        except ValueError as e:
            log.warning("worker %d: bad %r message: %s", slot.index, op, e)

    def _close_channel(self, slot: _Slot) -> None:
        for fut in slot.pending.values():
            fut.cancel()
        slot.pending.clear()
        if slot.channel is not None:
            slot.channel.close()
            slot.channel = None
        elif slot.sock is not None:
            slot.sock.close()
        slot.sock = None

    async def _drain_processes(self, slots: list[_Slot], drain: float) -> None:
        """Ask ``slots``' processes to drain and exit; kill the stragglers."""
        alive = [slot for slot in slots if slot.alive]
        for slot in alive:
            if slot.channel is None:
                continue
            with contextlib.suppress(ConnectionError, RuntimeError):
                slot.channel.send_nowait({"op": "stop", "drain": drain})
        exits = [slot.exited for slot in alive]
        if not exits:
            return
        # Workers force-close their own connections at the deadline;
        # kill_grace covers the time to do it and exit.
        _, late = await asyncio.wait(exits, timeout=drain + self._kill_grace)
        if not late:
            return
        stuck = [s for s in alive if not s.exited.done()]
        log.warning(
            "killing %d workers that did not exit in time: %s",
            len(stuck),
            ", ".join(str(s.pid) for s in stuck),
        )
        for slot in stuck:
            if slot.pid is not None:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(slot.pid, signal.SIGKILL)
        await asyncio.wait(late, timeout=self._kill_grace)

    def _release(self, slot: _Slot) -> None:
        for task in (slot.reader, slot.finishing, slot.restart):
            if task is not None:
                task.cancel()
        self._close_channel(slot)
        if slot.poller is not None:
            slot.poller.cancel()
            slot.poller = None
        if slot.pidfd is not None:
            slot.loop.remove_reader(slot.pidfd)
            os.close(slot.pidfd)
            slot.pidfd = None

    async def _stop(self, drain: float) -> None:
        self._stopping = True
        for slot in self._slots:
            if slot.restart is not None:
                slot.restart.cancel()
        await self._drain_processes([*self._slots, *self._retiring], drain)
        for slot in (*self._slots, *self._retiring):
            self._release(slot)
        self._running = False

    # ---- recycling -------------------------------------------------------------

    async def recycle(self, drain: float | None = None) -> None:
        """Replace every worker process with a fresh one, slot by slot.

        Each replacement is forked and must report ready before the old
        process is asked to drain (for ``drain`` seconds, by default the
        supervisor's), so the port always has a listener. Counters
        carry over to the new process. If a replacement fails to start,
        the old process keeps serving and :class:`WorkerStartError` is
        raised. Concurrent calls wait for the recycle in progress.
        """
        if not self._running or self._stopping:
            raise RuntimeError("supervisor is not running")
        drain = self._drain if drain is None else max(0.0, drain)
        async with self._recycling:
            for index in range(len(self._slots)):
                await self._recycle_slot(index, drain)

    async def _recycle_slot(self, index: int, drain: float) -> None:
        if self._stopping:
            return
        old = self._slots[index]
        new = _Slot(index, old.loop)
        new.restarts = old.restarts
        new.crashes = old.crashes
        await self._spawn(new)
        try:
            await self._await_ready(new)
        except WorkerStartError:
            await asyncio.wait({new.exited}, timeout=self._kill_grace)
            self._release(new)
            raise
        if old.restart is not None:
            old.restart.cancel()
        new.retired, old.retired = old.retired, WorkerReport()
        old.successor = new
        self._slots[index] = new
        log.info("worker %d recycled: pid %s -> %s", index, old.pid, new.pid)
        if not old.alive:
            self._release(old)
            return
        self._retiring.append(old)
        try:
            await self._drain_processes([old], drain)
        finally:
            self._retiring.remove(old)
            self._release(old)


def _try_reap(pid: int) -> int | None:
    """The exit code of ``pid`` if it has exited, without blocking."""
    done, status = os.waitpid(pid, os.WNOHANG)
    return os.waitstatus_to_exitcode(status) if done else None


def _describe(code: int) -> str:
    if code < 0:
        try:
            return f"signal {signal.Signals(-code).name}"
        except ValueError:
            return f"signal {-code}"
    return f"status {code}"


def _port(msg: dict[str, object], key: str) -> int | None:
    value = msg.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        return None
    return value


def _int(value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError("seq must be an integer")
    return value
