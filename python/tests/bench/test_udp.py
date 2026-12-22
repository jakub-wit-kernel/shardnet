# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import dataclasses
import struct

import pytest

from shardnet.bench.engine import Engine
from shardnet.bench.stats import Recorder
from shardnet.bench.udp import DatagramConn
from shardnet.bench.workload import Workload

from . import servers

UDP = Workload(proto="udp", conns=2, size=64, duration=0.2, warmup=0.02)


def workload(port: int, **changes: object) -> Workload:
    return dataclasses.replace(UDP, port=port, **changes)  # type: ignore[arg-type]


async def test_udp_echo_round_trips() -> None:
    async with servers.UdpServer(servers.UdpEcho()) as srv:
        snap = await Engine(workload(srv.port)).run()
    assert snap.requests > 20
    assert snap.lost == 0
    assert snap.error_total == 0
    assert snap.bytes == snap.requests * 64


async def test_dropped_datagrams_are_counted_as_lost() -> None:
    async with servers.UdpServer(servers.UdpEcho(drop_every=5)) as srv:
        w = workload(srv.port, udp_loss=0.01, duration=0.3)
        snap = await Engine(w).run()
    assert snap.lost >= 1
    assert snap.requests > snap.lost
    assert sum(slot.lost for slot in snap.series) == snap.lost
    assert snap.error_total == 0


async def test_silent_udp_server_loses_everything() -> None:
    async with servers.UdpServer(servers.UdpEcho(reply=False)) as srv:
        w = workload(srv.port, conns=1, warmup=0, udp_loss=0.02, duration=0.2)
        snap = await Engine(w).run()
    assert snap.requests == 0
    assert snap.lost >= 3


async def test_udp_without_a_server_reports_refusals() -> None:
    async with servers.UdpServer(servers.UdpEcho()) as srv:
        port = srv.port
    w = workload(port, conns=1, warmup=0, udp_loss=0.02, duration=0.15)
    snap = await Engine(w).run()
    assert snap.requests == 0
    assert snap.errors["connect"] >= 1


async def test_udp_open_loop() -> None:
    async with servers.UdpServer(servers.UdpEcho()) as srv:
        w = workload(srv.port, warmup=0, duration=0.3, rate=200)
        snap = await Engine(w).run()
    assert 45 <= snap.requests <= 75


class Listener:
    def __init__(self) -> None:
        self.freed = 0

    def on_capacity(self, conn: object, freed: int) -> None:
        self.freed += freed

    def on_closed(self, conn: object) -> None:
        pass


class FakeTransport:
    def __init__(self) -> None:
        self.sent: list[bytes] = []

    def sendto(self, data: bytes) -> None:
        self.sent.append(data)

    def close(self) -> None:
        pass


def test_late_replies_are_ignored() -> None:
    now = 0
    rec = Recorder(lambda: now)
    rec.start_measuring(0)
    listener = Listener()
    conn = DatagramConn(16, rec, listener, loss_ns=100, clock=lambda: now)
    transport = FakeTransport()
    conn.connection_made(transport)  # type: ignore[arg-type]
    conn.send(0, count=2)
    assert [struct.unpack_from("<Q", d)[0] for d in transport.sent] == [0, 1]
    now = 50
    conn.datagram_received(transport.sent[1], ("x", 1))
    assert rec.requests == 1
    now = 200
    conn.expire(now)
    assert rec.lost == 1
    assert listener.freed == 2
    conn.datagram_received(transport.sent[0], ("x", 1))  # too late
    conn.datagram_received(b"short", ("x", 1))
    assert conn.late == 1
    assert rec.requests == 1


def test_udp_requests_need_room_for_the_tag() -> None:
    with pytest.raises(ValueError, match="8 bytes"):
        DatagramConn(4, Recorder(), Listener(), loss_ns=1)
