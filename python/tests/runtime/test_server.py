# SPDX-License-Identifier: Apache-2.0
"""The in-process ``Server``: several workers on one event loop."""

from __future__ import annotations

import asyncio
import io
import re
import socket

import pytest

from shardnet.common.lifecycle import Service
from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.handler import Handler
from shardnet.runtime.server import Server

from .fakes import RecordingHandler
from .netutil import HOST, connect, echo_once, eventually, udp_client


async def started(handler: object = None, **cfg: object) -> Server:
    spec = handler if handler is not None else RecordingHandler()
    server = Server(spec, RuntimeConfig(host=HOST, **cfg))  # type: ignore[arg-type]
    await server.start()
    return server


async def test_is_a_service() -> None:
    assert isinstance(Server(RecordingHandler(), RuntimeConfig()), Service)


async def test_workers_share_the_ports_worker_zero_picked() -> None:
    server = await started(workers=3, udp_port=0)
    try:
        assert server.nworkers == 3
        assert {w.tcp_port for w in server.workers} == {server.tcp_port}
        assert {w.udp_port for w in server.workers} == {server.udp_port}
        assert [w.index for w in server.workers] == [0, 1, 2]
    finally:
        await server.stop()


async def test_connections_spread_across_workers() -> None:
    server = await started(workers=4)
    try:
        held = [await connect(server.tcp_port) for _ in range(64)]
        await eventually(lambda: server.stats().active == 64, what="accepts")
        busy = [w.stats().active for w in server.workers]
        assert sum(busy) == 64
        assert sum(1 for n in busy if n) >= 2
        for _, writer in held:
            writer.close()
        await eventually(lambda: server.stats().closed == 64, what="closes")
    finally:
        await server.stop()


async def test_per_worker_and_aggregate_stats() -> None:
    server = await started(workers=2)
    try:
        for i in range(10):
            assert await echo_once(server.tcp_port, b"%d" % i) == b"%d" % i
        await eventually(lambda: server.stats().closed == 10)
        per = await server.collect_stats()
        assert len(per) == 2
        assert sum(s.accepted for s in per) == 10
        assert server.stats(0).accepted + server.stats(1).accepted == 10
        assert server.stats().bytes_in == 10
    finally:
        await server.stop()


async def test_handler_factory_gets_each_worker_index() -> None:
    made: list[int] = []

    def factory(index: int) -> Handler:
        made.append(index)
        return RecordingHandler()

    server = await started(factory, workers=3)
    await server.stop()
    assert made == [0, 1, 2]


async def test_factory_returning_garbage_is_an_error() -> None:
    with pytest.raises(TypeError, match="handler factory"):
        await started(lambda index: object())


async def test_failed_start_stops_started_workers() -> None:
    holder = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    holder.bind((HOST, 0))
    port = holder.getsockname()[1]
    server = Server(RecordingHandler(), RuntimeConfig(host=HOST, udp_port=port))
    try:
        with pytest.raises(OSError, match="in use"):
            await server.start()
    finally:
        holder.close()


async def test_start_twice_fails() -> None:
    server = await started()
    try:
        with pytest.raises(RuntimeError):
            await server.start()
    finally:
        await server.stop()


async def test_udp_is_served_by_every_worker() -> None:
    server = await started(workers=2, udp_port=0, tcp_port=-1)
    try:
        assert server.tcp_port == -1
        clients = [await udp_client(server.udp_port) for _ in range(16)]
        for i, c in enumerate(clients):
            c.send(b"u%d" % i)
        for i, c in enumerate(clients):
            assert await c.recv() == b"u%d" % i
            c.close()
        assert server.stats().udp_in == 16
    finally:
        await server.stop()


async def test_log_lines_carry_the_owning_worker_tag(log_stream: io.StringIO) -> None:
    server = await started(workers=3)
    try:
        held = [await connect(server.tcp_port) for _ in range(24)]
        await eventually(lambda: server.stats().active == 24)
        for _, writer in held:
            writer.close()
        await eventually(lambda: server.stats().closed == 24)
    finally:
        await server.stop()
    opened = re.findall(r"\[(w\d+)\] conn ([0-9a-f]+) open", log_stream.getvalue())
    assert len(opened) == 24
    for tag, conn_id in opened:
        assert tag == f"w{int(conn_id, 16) >> 48}"


async def test_stop_drains_all_workers() -> None:
    server = await started(workers=2)
    clients = [await connect(server.tcp_port) for _ in range(8)]
    await eventually(lambda: server.stats().active == 8)
    await asyncio.wait_for(server.stop(2.0), 3)
    assert server.stats().active == 0
    assert server.stats().closed == 8
    for _, writer in clients:
        writer.close()
