# SPDX-License-Identifier: Apache-2.0
"""The worker-process side of the control protocol, run in-process."""

from __future__ import annotations

import asyncio
import os
import signal
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.control import ControlChannel
from shardnet.runtime.echo import EchoHandler
from shardnet.runtime.process import reset_after_fork, serve_worker
from shardnet.runtime.stats import Stats, WorkerReport

from .netutil import HOST, connect, echo_once, read_until_eof


@asynccontextmanager
async def worker_under_control(
    **cfg: Any,
) -> AsyncIterator[tuple[ControlChannel, asyncio.Task[int], dict[str, Any]]]:
    default_drain = cfg.pop("default_drain", 1.0)
    report_interval = cfg.pop("report_interval", 0.0)
    ours, theirs = socket.socketpair()
    chan = await ControlChannel.open(ours)
    task = asyncio.create_task(
        serve_worker(
            3,
            EchoHandler(),
            RuntimeConfig(host=HOST, udp_port=0, **cfg),
            theirs,
            default_drain=default_drain,
            report_interval=report_interval,
        )
    )
    try:
        ready = await asyncio.wait_for(chan.recv(), 5)
        assert ready is not None
        yield chan, task, ready
    finally:
        if not task.done():
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        chan.close()
        await chan.wait_closed()


async def test_reports_ready_with_its_ports() -> None:
    async with worker_under_control() as (_, _, ready):
        assert ready["op"] == "ready"
        assert ready["worker"] == 3
        assert ready["pid"] == os.getpid()
        assert ready["tcp_port"] > 0
        assert ready["udp_port"] > 0
        assert await echo_once(ready["tcp_port"], b"hi") == b"hi"


async def test_answers_stats_requests() -> None:
    async with worker_under_control() as (chan, _, ready):
        await echo_once(ready["tcp_port"], b"12345")
        await chan.send({"op": "stats", "seq": 11})
        reply = await asyncio.wait_for(chan.recv(), 5)
        assert reply is not None
        assert reply["op"] == "stats"
        assert reply["seq"] == 11
        assert reply["worker"] == 3
        report = WorkerReport.from_dict(reply)
        assert report.stats.accepted == 1
        assert report.stats.bytes_in == 5
        assert report.lifetimes.total == report.stats.closed


async def test_stop_drains_and_reports_final_stats() -> None:
    async with worker_under_control() as (chan, task, ready):
        reader, writer = await connect(ready["tcp_port"])
        await chan.send({"op": "stop", "drain": 2})
        stopped = await asyncio.wait_for(chan.recv(), 5)
        assert stopped is not None
        assert stopped["op"] == "stopped"
        assert Stats.from_dict(stopped["stats"]).closed == 1
        assert await asyncio.wait_for(task, 5) == 0
        assert await read_until_eof(reader) == b""
        writer.close()


async def test_supervisor_disappearing_stops_the_worker() -> None:
    async with worker_under_control() as (chan, task, _):
        chan.close()
        assert await asyncio.wait_for(task, 5) == 0


async def test_sigterm_drains_with_the_default_deadline() -> None:
    async with worker_under_control(default_drain=0.5) as (chan, task, ready):
        reader, writer = await connect(ready["tcp_port"])
        os.kill(os.getpid(), signal.SIGTERM)
        stopped = await asyncio.wait_for(chan.recv(), 5)
        assert stopped is not None
        assert stopped["op"] == "stopped"
        assert await asyncio.wait_for(task, 5) == 0
        assert await read_until_eof(reader) == b""
        writer.close()


async def test_garbage_from_the_supervisor_stops_the_worker() -> None:
    async with worker_under_control() as (chan, task, _):
        chan._writer.write(b"\x00garbage\n")
        assert await asyncio.wait_for(task, 5) == 0


async def test_unknown_ops_are_ignored() -> None:
    async with worker_under_control() as (chan, task, _):
        await chan.send({"op": "reticulate"})
        await chan.send({"op": "stats", "seq": 1})
        reply = await asyncio.wait_for(chan.recv(), 5)
        assert reply is not None
        assert reply["seq"] == 1
        assert not task.done()


async def test_reset_after_fork_closes_inherited_sockets() -> None:
    a, b = socket.socketpair()
    previous = signal.getsignal(signal.SIGINT)
    previous_term = signal.getsignal(signal.SIGTERM)
    try:
        # Safe in-process apart from the signal changes, restored below;
        # the running-loop reset is undone by asyncio on the next await.
        loop = asyncio.get_running_loop()
        reset_after_fork([a])
        asyncio.events._set_running_loop(loop)
        assert a.fileno() == -1
        b.settimeout(5)
        assert b.recv(1) == b""
        assert signal.getsignal(signal.SIGINT) == signal.SIG_IGN
    finally:
        signal.signal(signal.SIGINT, previous)
        signal.signal(signal.SIGTERM, previous_term)
        b.close()


async def test_pushes_stats_reports_unasked() -> None:
    async with worker_under_control(report_interval=0.02) as (chan, _, ready):
        await echo_once(ready["tcp_port"], b"abc")
        for _ in range(50):
            msg = await asyncio.wait_for(chan.recv(), 5)
            assert msg is not None
            assert msg["op"] == "stats"
            assert msg["seq"] is None
            if Stats.from_dict(msg["stats"]).bytes_in == 3:
                break
        else:
            raise AssertionError("no report ever showed the echo")
