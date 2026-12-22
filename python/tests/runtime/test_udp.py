# SPDX-License-Identifier: Apache-2.0
"""UDP datagrams: size limit, shedding and send failures."""

from __future__ import annotations

import asyncio
import io
import socket
from typing import Any

import pytest

from shardnet.common.errors import ConfigError
from shardnet.runtime.config import RuntimeConfig
from shardnet.runtime.connection import Connection
from shardnet.runtime.handler import Handler, PeerAddress
from shardnet.runtime.shard import Shard
from shardnet.runtime.udp import DatagramEndpoint
from shardnet.runtime.worker import Worker

from .fakes import RecordingHandler
from .netutil import connect, eventually, running_worker, udp_client


class FakeDatagramTransport(asyncio.DatagramTransport):
    def __init__(self, endpoint: DatagramEndpoint) -> None:
        super().__init__()
        self.endpoint = endpoint
        self.sent: list[tuple[bytes, Any]] = []
        self.buffered = 0
        self.fail: OSError | None = None
        self.closing = False

    def sendto(self, data: Any, addr: Any = None) -> None:
        if self.fail is not None:
            self.endpoint.error_received(self.fail)
            return
        self.sent.append((bytes(data), addr))

    def get_write_buffer_size(self) -> int:
        return self.buffered

    def is_closing(self) -> bool:
        return self.closing

    def close(self) -> None:
        self.closing = True
        self.endpoint.connection_lost(None)


async def make_endpoint(
    handler: Handler, **cfg: Any
) -> tuple[Shard, DatagramEndpoint, FakeDatagramTransport]:
    cfg.setdefault("udp_port", 0)
    shard = Shard(1, handler, RuntimeConfig(**cfg))
    endpoint = DatagramEndpoint(shard)
    t = FakeDatagramTransport(endpoint)
    endpoint.connection_made(t)
    return shard, endpoint, t


ADDR = ("127.0.0.1", 9999)


async def test_datagrams_reach_the_handler_and_replies_are_counted() -> None:
    h = RecordingHandler()
    shard, endpoint, t = await make_endpoint(h)
    endpoint.datagram_received(b"ping", ADDR)
    assert endpoint.worker == 1
    assert h.datagrams == [(b"ping", ADDR)]
    assert t.sent == [(b"ping", ADDR)]
    snap = shard.snapshot()
    assert snap.udp_in == 1
    assert snap.udp_out == 1
    assert snap.udp_dropped == 0


async def test_oversized_datagrams_are_dropped() -> None:
    h = RecordingHandler()
    shard, endpoint, _ = await make_endpoint(h, udp_max_datagram=4)
    endpoint.datagram_received(b"12345", ADDR)
    endpoint.datagram_received(b"1234", ADDR)
    assert [d for d, _ in h.datagrams] == [b"1234"]
    snap = shard.snapshot()
    assert snap.udp_in == 1
    assert snap.udp_dropped == 1


async def test_replies_are_shed_when_asyncio_is_already_buffering() -> None:
    shard, endpoint, t = await make_endpoint(RecordingHandler(), max_pending_out=1000)
    t.buffered = 1000
    assert not endpoint.sendto(b"x", ADDR)
    assert endpoint.pending_out == 1000
    t.buffered = 999
    assert endpoint.sendto(b"x", ADDR)
    snap = shard.snapshot()
    assert snap.udp_dropped == 1
    assert snap.udp_out == 1


async def test_failed_sends_count_as_dropped() -> None:
    shard, endpoint, t = await make_endpoint(RecordingHandler())
    t.fail = OSError("network unreachable")
    assert not endpoint.sendto(b"x", ADDR)
    snap = shard.snapshot()
    assert snap.udp_out == 0
    assert snap.udp_dropped == 1


async def test_send_after_close_is_dropped() -> None:
    shard, endpoint, _ = await make_endpoint(RecordingHandler())
    endpoint.close()
    await endpoint.wait_closed()
    assert not endpoint.sendto(b"x", ADDR)
    assert endpoint.pending_out == 0
    assert shard.snapshot().udp_dropped == 1


async def test_handler_exception_is_logged(log_stream: io.StringIO) -> None:
    class Broken(RecordingHandler):
        def on_datagram(
            self, endpoint: DatagramEndpoint, data: bytes, addr: PeerAddress
        ) -> None:
            raise ValueError("bad datagram")

    shard, endpoint, _ = await make_endpoint(Broken())
    endpoint.datagram_received(b"x", ADDR)
    assert "bad datagram" in log_stream.getvalue()
    assert shard.snapshot().udp_in == 1


async def test_udp_without_on_datagram_is_rejected() -> None:
    class TcpOnly(Handler):
        def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
            return len(data)

    with pytest.raises(ConfigError, match="on_datagram"):
        Worker(0, TcpOnly(), RuntimeConfig(udp_port=0))


async def test_udp_echo_over_a_real_socket() -> None:
    async with running_worker(RecordingHandler(), udp_port=0, tcp_port=-1) as w:
        assert w.tcp_port == -1
        assert w.udp_port > 0
        client = await udp_client(w.udp_port)
        try:
            for i in range(20):
                client.send(f"dgram-{i}".encode())
                assert await client.recv() == f"dgram-{i}".encode()
        finally:
            client.close()
        st = w.stats()
        assert st.udp_in == 20
        assert st.udp_out == 20


async def test_oversized_datagram_over_a_real_socket() -> None:
    h = RecordingHandler()
    async with running_worker(h, udp_port=0, udp_max_datagram=512) as w:
        client = await udp_client(w.udp_port)
        try:
            client.send(b"x" * 513)
            client.send(b"y" * 512)
            assert await client.recv() == b"y" * 512
            await eventually(lambda: w.stats().udp_dropped == 1, what="drop")
            assert client.received.empty()
            assert [d for d, _ in h.datagrams] == [b"y" * 512]
        finally:
            client.close()


async def test_tcp_and_udp_share_one_worker() -> None:
    async with running_worker(RecordingHandler(), udp_port=0) as w:
        assert w.tcp_port > 0
        assert w.udp_port > 0
        assert w.udp is not None
        assert w.udp.worker == 0
    assert w.udp is None


async def test_failed_udp_bind_releases_the_tcp_socket() -> None:
    # A socket without SO_REUSEPORT makes the worker's UDP bind fail.
    holder = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    holder.bind(("127.0.0.1", 0))
    try:
        port = holder.getsockname()[1]
        cfg = RuntimeConfig(host="127.0.0.1", udp_port=port)
        w = Worker(0, RecordingHandler(), cfg)
        with pytest.raises(OSError, match="in use"):
            await w.start()
    finally:
        holder.close()
    assert w.tcp_port > 0
    with pytest.raises(ConnectionRefusedError):
        await connect(w.tcp_port)
