# SPDX-License-Identifier: Apache-2.0
"""A single ``Worker`` serving real sockets."""

from __future__ import annotations

import asyncio
import hashlib
import os
import select
import socket
import time

import pytest

from shardnet.common.errors import ConfigError
from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.handler import Handler
from shardnet.runtime.worker import Worker

from .fakes import RecordingHandler
from .netutil import connect, echo_once, eventually, read_until_eof, running_worker


async def test_echo_over_a_real_socket() -> None:
    async with running_worker(RecordingHandler()) as w:
        assert w.tcp_port > 0
        assert await echo_once(w.tcp_port, b"hello shardnet") == b"hello shardnet"
        await eventually(lambda: w.stats().closed == 1, what="close counted")
        st = w.stats()
        assert st.accepted == 1
        assert st.active == 0
        assert st.bytes_in == st.bytes_out == 14


async def test_handler_without_on_data_is_rejected() -> None:
    with pytest.raises(ConfigError, match="on_data"):
        Worker(0, Handler(), RuntimeConfig())


async def test_start_twice_fails() -> None:
    async with running_worker(RecordingHandler()) as w:
        with pytest.raises(RuntimeError):
            await w.start()


async def test_large_payload_with_concurrent_partial_reads() -> None:
    payload = os.urandom(8 << 20)
    async with running_worker(RecordingHandler(), read_chunk=16 * 1024) as w:
        reader, writer = await connect(w.tcp_port)

        async def pump() -> None:
            for off in range(0, len(payload), 100_003):
                writer.write(payload[off : off + 100_003])
                await writer.drain()
            writer.write_eof()

        sender = asyncio.create_task(pump())
        echoed = await read_until_eof(reader, within=20)
        await sender
        writer.close()
        assert hashlib.sha256(echoed).digest() == hashlib.sha256(payload).digest()


async def test_many_concurrent_connections() -> None:
    n = 200
    async with running_worker(RecordingHandler()) as w:
        results = await asyncio.gather(
            *(echo_once(w.tcp_port, f"client-{i}".encode() * 50) for i in range(n))
        )
        for i, got in enumerate(results):
            assert got == f"client-{i}".encode() * 50
        await eventually(lambda: w.stats().closed == n, what="all closed")
        assert w.stats().accepted == n


async def test_stop_closes_live_connections() -> None:
    h = RecordingHandler()
    w = Worker(0, h, RuntimeConfig(host="127.0.0.1"))
    await w.start()
    reader, writer = await connect(w.tcp_port)
    await eventually(lambda: len(w.connections()) == 1, what="accept")
    await w.stop()
    assert await read_until_eof(reader) == b""
    assert h.closes() == 1
    assert w.stats().active == 0
    writer.close()
    await w.stop()


async def test_stopped_worker_refuses_connections() -> None:
    w = Worker(0, RecordingHandler(), RuntimeConfig(host="127.0.0.1"))
    await w.start()
    port = w.tcp_port
    await w.stop()
    with pytest.raises(ConnectionRefusedError):
        await connect(port)


async def test_listen_backlog_is_not_reset_by_asyncio() -> None:
    """Handshakes complete in the kernel queue up to the configured backlog."""
    n = 300
    async with running_worker(RecordingHandler(), backlog=1024) as w:
        clients = [socket.socket() for _ in range(n)]
        try:
            for s in clients:
                s.setblocking(False)
                s.connect_ex(("127.0.0.1", w.tcp_port))
            # The loop is not running, so nothing is accepted meanwhile:
            # only the listen queue can hold these connections.
            deadline = time.monotonic() + 2.0
            pending = set(clients)
            while pending and time.monotonic() < deadline:
                _, ready, _ = select.select([], list(pending), [], 0.05)
                pending.difference_update(ready)
            assert not pending, f"{len(pending)} handshakes never completed"
        finally:
            for s in clients:
                s.close()
