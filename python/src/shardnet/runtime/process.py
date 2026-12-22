# SPDX-License-Identifier: Apache-2.0
"""What runs inside a forked worker process.

A worker process is one :class:`~shardnet.runtime.worker.Worker` on a
fresh event loop, driven over a control channel by the supervisor:

1. :func:`reset_after_fork` scrubs state inherited from the parent.
2. :func:`serve_worker` binds, reports ``ready``, answers ``stats``
   requests and drains on ``stop``, on SIGTERM, or when the supervisor
   disappears (its end of the channel reaches EOF). It also pushes its
   stats every ``report_interval`` seconds unasked, so a worker that
   crashes takes at most one interval's worth of counters with it.

Fork safety: the child is created by ``os.fork()`` from inside the
supervisor's running loop. Nothing of that loop may be reused; the child
builds its own loop with ``asyncio.run`` only after the reset.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import socket
from collections.abc import Iterable

from shardnet.common.errors import ProtocolError
from shardnet.common.lifecycle import ShutdownSignal
from shardnet.common.log import get_logger, set_worker_tag

from .config import RuntimeConfig
from .control import ControlChannel
from .handler import HandlerSpec, resolve_handler
from .worker import Worker

__all__ = ["pin_to_cpu", "reset_after_fork", "run_worker_process", "serve_worker"]

log = get_logger("runtime")


def reset_after_fork(inherited: Iterable[socket.socket | int] = ()) -> None:
    """Make a just-forked child safe to start its own event loop.

    - The parent's loop still counts as running in this thread (3.12+
      clears that in an at-fork hook; 3.11 does not), so ``asyncio.run``
      would refuse to start.
    - The signal wakeup fd is the parent loop's self-pipe, shared across
      the fork: a signal delivered to the child would wake the parent
      and look like the parent's own.
    - SIGINT and SIGHUP are ignored: a terminal's Ctrl-C or hangup
      reaches the whole process group, and the supervisor decides how
      its workers stop or are recycled.
    - ``inherited`` sockets and descriptors (the supervisor's ends of
      other workers' channels, its pidfds) are closed, or a worker would
      keep a sibling's channel open after the supervisor died. Sockets
      are detached first so the parent's socket objects can never close
      a reused descriptor.
    """
    asyncio.events._set_running_loop(None)
    signal.set_wakeup_fd(-1)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    for item in inherited:
        with contextlib.suppress(OSError):
            fd = item if isinstance(item, int) else item.detach()
            if fd >= 0:
                os.close(fd)


def pin_to_cpu(index: int) -> int | None:
    """Restrict this process to one of the CPUs it may use; returns it.

    Worker ``i`` gets the ``i``-th allowed CPU (wrapping around), so with
    one worker per CPU each shard keeps its core, its caches and its
    connections' data to itself. Returns None where affinity is
    unsupported.
    """
    try:
        allowed = sorted(os.sched_getaffinity(0))
        cpu = allowed[index % len(allowed)]
        os.sched_setaffinity(0, {cpu})
    except (AttributeError, OSError) as e:
        log.warning("cannot pin worker %d to a CPU: %s", index, e)
        return None
    return cpu


def run_worker_process(
    index: int,
    handler: HandlerSpec,
    config: RuntimeConfig,
    channel_sock: socket.socket,
    *,
    tcp_port: int | None,
    udp_port: int | None,
    default_drain: float,
    report_interval: float = 1.0,
) -> int:
    """Body of a worker process after the fork; returns its exit status."""
    set_worker_tag(f"w{index}")
    try:
        return asyncio.run(
            serve_worker(
                index,
                handler,
                config,
                channel_sock,
                tcp_port=tcp_port,
                udp_port=udp_port,
                default_drain=default_drain,
                report_interval=report_interval,
            )
        )
    except Exception:
        log.exception("worker %d failed", index)
        return 1


async def serve_worker(
    index: int,
    handler: HandlerSpec,
    config: RuntimeConfig,
    channel_sock: socket.socket,
    *,
    tcp_port: int | None = None,
    udp_port: int | None = None,
    default_drain: float = 5.0,
    report_interval: float = 1.0,
) -> int:
    """Run one worker under supervisor control until told to stop.

    ``report_interval`` <= 0 turns the unsolicited stats reports off.
    """
    channel = await ControlChannel.open(channel_sock)
    worker = Worker(
        index,
        resolve_handler(handler, index),
        config,
        tcp_port=tcp_port,
        udp_port=udp_port,
    )
    # Handle SIGTERM before announcing readiness: once the supervisor
    # hears "ready" it may forward a signal at any moment.
    try:
        async with ShutdownSignal((signal.SIGTERM,)) as term:
            await worker.start()
            await channel.send(
                {
                    "op": "ready",
                    "worker": index,
                    "pid": os.getpid(),
                    "tcp_port": worker.tcp_port,
                    "udp_port": worker.udp_port,
                }
            )
            reporter = asyncio.ensure_future(
                _report_stats(worker, channel, report_interval)
            )
            try:
                drain = await _serve_commands(worker, channel, term, default_drain)
            finally:
                reporter.cancel()
        await worker.stop(drain)
        with contextlib.suppress(ConnectionError):
            await channel.send(
                {"op": "stopped", "worker": index, **worker.report().to_dict()}
            )
    finally:
        await worker.stop(0.0)
        channel.close()
        await channel.wait_closed()
    return 0


async def _serve_commands(
    worker: Worker,
    channel: ControlChannel,
    term: ShutdownSignal,
    default_drain: float,
) -> float:
    """Answer the supervisor until a stop; returns the drain to use."""
    drain = default_drain
    commands = asyncio.ensure_future(_commands(worker, channel))
    terminated = asyncio.ensure_future(term.wait())
    try:
        done, _ = await asyncio.wait(
            {commands, terminated}, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        for task in (commands, terminated):
            task.cancel()
    if commands in done and not commands.cancelled():
        requested = commands.result()
        if requested is not None:
            drain = requested
    else:
        log.info("received SIGTERM, draining (up to %.1f s)", drain)
    return drain


async def _report_stats(
    worker: Worker, channel: ControlChannel, interval: float
) -> None:
    if interval <= 0:
        return
    while True:
        await asyncio.sleep(interval)
        try:
            await channel.send(_stats_message(worker, None))
        except ConnectionError:
            return


def _stats_message(worker: Worker, seq: object) -> dict[str, object]:
    """A stats report; ``seq`` is None when nobody asked for it."""
    return {
        "op": "stats",
        "seq": seq,
        "worker": worker.index,
        **worker.report().to_dict(),
    }


async def _commands(worker: Worker, channel: ControlChannel) -> float | None:
    """Handle requests; returns the requested drain, None if the peer left."""
    while True:
        try:
            msg = await channel.recv()
        except ProtocolError as e:
            log.warning("control channel: %s; draining", e)
            return None
        if msg is None:
            log.warning("supervisor went away, draining")
            return None
        op = msg["op"]
        if op == "stats":
            with contextlib.suppress(ConnectionError):
                await channel.send(_stats_message(worker, msg.get("seq")))
        elif op == "stop":
            drain = msg.get("drain")
            if isinstance(drain, int | float) and not isinstance(drain, bool):
                return max(0.0, float(drain))
            return None
        else:
            log.warning("unknown control op %r", op)
