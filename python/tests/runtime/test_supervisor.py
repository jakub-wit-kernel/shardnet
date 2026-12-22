# SPDX-License-Identifier: Apache-2.0
"""The forking supervisor, exercised through a real multi-process server."""

from __future__ import annotations

import asyncio
import json
import os
import signal
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest

from shardnet.common.errors import ConfigError
from shardnet.common.histogram import Histogram as LogLinear
from shardnet.common.lifecycle import Service
from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.echo import EchoHandler
from shardnet.runtime.stats import Stats, WorkerReport
from shardnet.runtime.supervisor import RestartPolicy, Supervisor, _Slot

from .netutil import connect, echo_once, eventually, read_until_eof
from .procutil import ServerProcess, process_gone

APP = str(Path(__file__).with_name("supervised.py"))


@asynccontextmanager
async def supervised(*args: str) -> AsyncIterator[tuple[ServerProcess, dict[str, Any]]]:
    proc = await ServerProcess.start([APP, *args])
    try:
        ready = json.loads(await proc.next_line())
        yield proc, ready
    finally:
        await proc.close()


async def ask(port: int, command: bytes) -> bytes:
    reader, writer = await connect(port)
    try:
        writer.write(command)
        return await asyncio.wait_for(reader.read(64), 5)
    finally:
        writer.close()


async def until(check: Callable[[], Any], within: float = 10.0) -> Any:
    """Retry an async check until it returns a truthy value."""
    deadline = asyncio.get_running_loop().time() + within
    while True:
        try:
            result = await check()
        except OSError:
            result = None
        if result:
            return result
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition never held")
        await asyncio.sleep(0.02)


# ---- restart policy -------------------------------------------------------


def test_backoff_doubles_up_to_the_cap() -> None:
    policy = RestartPolicy(backoff_initial=0.1, backoff_max=1.0)
    assert [policy.delay(n) for n in range(6)] == [0.0, 0.1, 0.2, 0.4, 0.8, 1.0]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"backoff_initial": -1.0},
        {"backoff_initial": 2.0, "backoff_max": 1.0},
        {"max_restarts": -1},
        {"window": 0.0},
    ],
)
def test_restart_policy_validation(kwargs: dict[str, float]) -> None:
    with pytest.raises(ConfigError):
        RestartPolicy(**kwargs)  # type: ignore[arg-type]


def test_supervisor_is_a_service() -> None:
    assert isinstance(Supervisor(EchoHandler(), RuntimeConfig()), Service)


async def test_collect_stats_before_start_is_empty() -> None:
    sup = Supervisor(EchoHandler(), RuntimeConfig())
    assert await sup.collect_stats() == []
    assert sup.tcp_port == -1
    assert sup.workers() == []
    with pytest.raises(RuntimeError):
        await sup.wait_failed()


# ---- real worker processes ---------------------------------------------


async def test_workers_are_separate_processes_sharing_a_port() -> None:
    async with supervised("--workers", "2") as (proc, ready):
        port = ready["tcp_port"]
        pids = set(ready["pids"])
        assert len(pids) == 2
        assert proc.proc.pid not in pids
        seen = {int(await ask(port, b"pid")) for _ in range(40)}
        assert seen <= pids
        assert await echo_once(port, b"through a worker process") == (
            b"through a worker process"
        )
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
        final = json.loads(await proc.next_line())
        assert final["stats"]["accepted"] == 41
        assert final["stats"]["active"] == 0
        assert all(process_gone(pid) for pid in pids)


async def test_crashed_worker_is_restarted() -> None:
    async with supervised("--workers", "1") as (proc, ready):
        port = ready["tcp_port"]
        (first,) = ready["pids"]
        assert await echo_once(port, b"before") == b"before"
        reader, writer = await connect(port)
        writer.write(b"crash")
        with pytest.raises((ConnectionError, asyncio.IncompleteReadError)):
            await asyncio.wait_for(reader.readexactly(1), 5)
        writer.close()
        await proc.wait_stderr("exited with status 3; restarting in")
        second = int(await until(lambda: ask(port, b"pid")))
        assert second != first
        assert process_gone(first)
        assert await echo_once(port, b"after") == b"after"
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
        final = json.loads(await proc.next_line())
        assert final["restarts"] == 1
        assert final["stats"]["accepted"] >= 2


async def crash_worker(proc: ServerProcess, port: int, exits: int) -> None:
    """Crash whichever worker answers, once it is serving."""
    await until(lambda: ask(port, b"pid"))
    _, writer = await connect(port)
    writer.write(b"crash")
    writer.close()
    deadline = asyncio.get_running_loop().time() + 10
    while proc.stderr.count("exited with status 3") < exits:
        assert asyncio.get_running_loop().time() < deadline, proc.stderr
        await asyncio.sleep(0.01)


async def test_crash_loop_gives_up_and_fails() -> None:
    async with supervised("--workers", "1", "--max-restarts", "1") as (proc, ready):
        port = ready["tcp_port"]
        await crash_worker(proc, port, 1)
        await crash_worker(proc, port, 2)
        await proc.wait_stderr("crash-looping")
        assert await proc.wait() == 1


async def test_sigterm_drains_then_forces_at_the_deadline() -> None:
    async with supervised("--workers", "1", "--drain", "0.3") as (proc, ready):
        reader, writer = await connect(ready["tcp_port"], rcvbuf=4096)
        writer.write(b"blast")
        await asyncio.sleep(0.1)
        started = asyncio.get_running_loop().time()
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
        elapsed = asyncio.get_running_loop().time() - started
        assert 0.25 <= elapsed < 3.0
        assert "forcing 1 connections closed" in proc.stderr
        writer.close()
        reader.feed_eof()


async def test_idle_workers_exit_promptly_on_sigint() -> None:
    async with supervised("--workers", "2", "--drain", "5") as (proc, ready):
        _, writer = await connect(ready["tcp_port"])
        started = asyncio.get_running_loop().time()
        proc.signal(signal.SIGINT)
        assert await proc.wait() == 0
        assert asyncio.get_running_loop().time() - started < 2.0
        writer.close()


async def test_stuck_worker_is_killed_after_drain_and_grace() -> None:
    args = ("--workers", "1", "--drain", "0.2", "--kill-grace", "0.3")
    async with supervised(*args) as (proc, ready):
        reader, writer = await connect(ready["tcp_port"])
        writer.write(b"hang")
        assert await asyncio.wait_for(reader.readexactly(7), 5) == b"hanging"
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
        assert "killing 1 workers" in proc.stderr
        assert "SIGKILL" in proc.stderr
        assert all(process_gone(pid) for pid in ready["pids"])
        writer.close()


async def test_workers_drain_and_exit_if_the_supervisor_dies() -> None:
    async with supervised("--workers", "2") as (proc, ready):
        reader, writer = await connect(ready["tcp_port"])
        proc.proc.kill()
        await proc.wait()
        for pid in ready["pids"]:
            await eventually(lambda p=pid: process_gone(p), within=10, what="exit")
        assert await read_until_eof(reader) == b""
        writer.close()


async def test_worker_pids_are_not_the_supervisor() -> None:
    async with supervised("--workers", "1") as (proc, ready):
        assert os.getpid() not in ready["pids"]
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0


async def test_a_dead_workers_counters_are_retired_not_lost() -> None:
    sup = Supervisor(EchoHandler(), RuntimeConfig(workers=1))
    loop = asyncio.get_running_loop()
    slot = _Slot(0, loop)
    sup._slots = [slot]
    slot.pid = 12345
    stats = Stats(accepted=7, closed=5, active=2, pending_out=100)
    slot.last = WorkerReport(stats, LogLinear([10, 20]))
    sup._reaped(slot, 12345, 3)
    assert slot.pid is None
    assert slot.exited.result() == 3
    assert slot.retired.stats == Stats(accepted=7, closed=5)
    assert slot.retired.lifetimes.total == 2
    slot.last = WorkerReport(Stats(accepted=1, active=1), LogLinear([30]))
    assert await sup.collect_stats() == [Stats(accepted=8, closed=5, active=1)]
    (report,) = await sup.collect_reports()
    assert report.lifetimes.total == 3


async def test_crashes_outside_the_window_are_forgotten() -> None:
    sup = Supervisor(
        EchoHandler(),
        RuntimeConfig(workers=1),
        restart=RestartPolicy(max_restarts=1, window=0.05),
    )
    loop = asyncio.get_running_loop()
    sup._failed = asyncio.Event()
    slot = _Slot(0, loop)
    sup._slots = [slot]
    sup._running = True
    sup._stopping = True  # count crashes without actually respawning

    def crash(pid: int) -> None:
        sup._crashed(slot, pid, 3)
        if slot.restart is not None:
            slot.restart.cancel()

    crash(1)
    assert not slot.given_up
    crash(2)
    assert slot.given_up
    assert sup._failed.is_set()
    slot.given_up = False
    slot.crashes.clear()
    slot.crashes.append(loop.time() - 1.0)
    crash(3)
    assert not slot.given_up
    assert len(slot.crashes) == 1


async def test_unsolicited_reports_update_the_last_known_stats() -> None:
    sup = Supervisor(EchoHandler(), RuntimeConfig(workers=1))
    slot = _Slot(0, asyncio.get_running_loop())
    sup._slots = [slot]
    sup._dispatch(slot, {"op": "stats", "seq": None, "stats": {"accepted": 4}})
    assert slot.last.stats == Stats(accepted=4)
    sup._dispatch(slot, {"op": "stats", "seq": None, "stats": {"accepted": -1}})
    sup._dispatch(slot, {"op": "stats", "seq": None, "stats": {}, "lifetimes": 5})
    sup._dispatch(slot, {"op": "stats", "seq": "x", "stats": {"accepted": 5}})
    sup._dispatch(slot, {"op": "mystery"})
    assert slot.last.stats.accepted == 5


async def test_pinned_workers_each_get_one_cpu() -> None:
    allowed = sorted(os.sched_getaffinity(0))
    async with supervised("--workers", "2", "--pin-cpus") as (proc, ready):
        port = ready["tcp_port"]
        seen: dict[int, str] = {}
        for _ in range(40):
            pid, _, cpus = (await ask(port, b"cpus")).decode().partition(":")
            seen[int(pid)] = cpus
        assert all("," not in cpus for cpus in seen.values())
        assert {int(c) for c in seen.values()} <= set(allowed)
        if len(allowed) >= 2 and len(seen) == 2:
            assert len(set(seen.values())) == 2
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0


async def test_unpinned_workers_keep_every_cpu() -> None:
    allowed = ",".join(map(str, sorted(os.sched_getaffinity(0))))
    async with supervised("--workers", "1") as (proc, ready):
        reply = (await ask(ready["tcp_port"], b"cpus")).decode()
        assert reply.partition(":")[2] == allowed
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0


# ---- recycling -------------------------------------------------------------


async def test_recycle_replaces_every_worker_and_keeps_counters() -> None:
    async with supervised("--workers", "2") as (proc, ready):
        port = ready["tcp_port"]
        old = set(ready["pids"])
        for _ in range(5):
            assert await echo_once(port, b"before") == b"before"
        proc.signal(signal.SIGHUP)
        new = set(json.loads(await proc.next_line())["pids"])
        assert len(new) == 2
        assert not new & old
        assert all(process_gone(pid) for pid in old)
        seen = {int(await ask(port, b"pid")) for _ in range(20)}
        assert seen <= new
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
        final = json.loads(await proc.next_line())
        assert final["stats"]["accepted"] == 25
        assert final["stats"]["closed"] == 25
        assert final["restarts"] == 0
        await proc.wait_stderr("recycled: pid")


async def test_recycle_drains_open_connections_on_the_old_process() -> None:
    async with supervised("--workers", "1", "--recycle-drain", "5") as (proc, ready):
        port = ready["tcp_port"]
        (old,) = ready["pids"]
        reader, writer = await connect(port)
        writer.write(b"pid")
        assert int(await asyncio.wait_for(reader.read(64), 5)) == old
        proc.signal(signal.SIGHUP)
        # The default on_shutdown closes after flushing: a clean EOF.
        assert await read_until_eof(reader, within=5) == b""
        writer.close()
        (new,) = json.loads(await proc.next_line())["pids"]
        assert new != old
        assert process_gone(old)
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0
        final = json.loads(await proc.next_line())
        assert final["stats"]["accepted"] == 1
        assert final["stats"]["closed"] == 1


async def test_the_port_is_never_refused_while_recycling() -> None:
    async with supervised("--workers", "2") as (proc, ready):
        port = ready["tcp_port"]
        proc.signal(signal.SIGHUP)
        answered = 0
        done = asyncio.ensure_future(proc.next_line())
        while not done.done():
            # Refusal (ECONNREFUSED) would mean no process was listening,
            # which recycling must never allow. A connection still queued at
            # an old process when it stops listening is reset instead, which
            # the kernel allows. Under load the reset can arrive before
            # asyncio has read the connect result, so connect() itself may
            # report it.
            try:
                reader, writer = await connect(port)
            except ConnectionResetError:
                continue
            try:
                writer.write(b"x")
                if await asyncio.wait_for(reader.read(1), 5) == b"x":
                    answered += 1
            except ConnectionResetError:
                pass
            finally:
                writer.close()
        assert answered > 0
        assert "pids" in json.loads(done.result())
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0


async def test_a_hung_worker_is_killed_when_recycled() -> None:
    args = ("--workers", "1", "--recycle-drain", "0.2", "--kill-grace", "0.3")
    async with supervised(*args) as (proc, ready):
        port = ready["tcp_port"]
        (old,) = ready["pids"]
        reader, writer = await connect(port)
        writer.write(b"hang")
        assert await asyncio.wait_for(reader.readexactly(7), 5) == b"hanging"
        proc.signal(signal.SIGHUP)
        (new,) = json.loads(await proc.next_line())["pids"]
        assert new != old
        assert process_gone(old)
        await proc.wait_stderr("killing 1 workers")
        writer.close()
        assert await echo_once(port, b"fresh") == b"fresh"
        proc.signal(signal.SIGTERM)
        assert await proc.wait() == 0


async def test_recycle_requires_a_running_supervisor() -> None:
    sup = Supervisor(EchoHandler(), RuntimeConfig(workers=1))
    with pytest.raises(RuntimeError, match="not running"):
        await sup.recycle()
