# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import socket

import pytest

from shardnet.dns.constants import Flag, RRType
from shardnet.dns.message import Message, Question
from shardnet.dns.name import Name
from shardnet.dns.ratelimit import RateLimiter, client_network
from shardnet.dns.server import DnsServer
from shardnet.dns.transport import Server, new_query_id, tcp_exchange

from .fakes import eventually


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_client_networks() -> None:
    assert client_network("192.0.2.77") == "192.0.2.0/24"
    assert client_network("2001:db8:1:2:3::4") == "2001:db8:1::/56"
    assert client_network("fe80::1%eth0") == "fe80::/56"
    assert client_network("not-an-ip") == "not-an-ip"


def test_burst_then_steady_rate() -> None:
    clock = Clock()
    limiter = RateLimiter(rate=2, burst=3, clock=clock)
    assert [limiter.allow("192.0.2.1") for _ in range(4)] == [True, True, True, False]
    clock.now += 0.5  # one token back at 2 per second
    assert limiter.allow("192.0.2.1")
    assert not limiter.allow("192.0.2.1")
    clock.now += 100  # refills only up to the burst
    assert sum(limiter.allow("192.0.2.1") for _ in range(10)) == 3


def test_neighbours_share_a_bucket_but_other_networks_do_not() -> None:
    limiter = RateLimiter(rate=1, burst=1, clock=Clock())
    assert limiter.allow("192.0.2.1")
    assert not limiter.allow("192.0.2.200")
    assert limiter.allow("198.51.100.1")


def test_table_is_bounded() -> None:
    limiter = RateLimiter(rate=1, burst=1, max_clients=10, clock=Clock())
    for i in range(100):
        limiter.allow(f"10.0.{i}.1")
    assert len(limiter) == 10
    # The oldest network was forgotten, so it starts with a fresh bucket.
    assert limiter.allow("10.0.0.1")


def test_bad_settings() -> None:
    with pytest.raises(ValueError, match="rate"):
        RateLimiter(rate=0)
    with pytest.raises(ValueError, match="burst"):
        RateLimiter(rate=1, burst=0)
    assert RateLimiter(rate=0.5).burst == 1


class Echo:
    async def resolve(self, query: Message) -> Message:
        return query.make_response()


def query() -> Message:
    return Message(
        id=new_query_id(), questions=[Question(Name.from_text("a.example."), RRType.A)]
    )


async def test_server_limits_udp_and_slips_truncated_replies() -> None:
    srv = DnsServer(
        Echo(), "127.0.0.1", 0, rate_limiter=RateLimiter(rate=0.001, burst=2), slip=2
    )
    await srv.start()
    try:
        loop = asyncio.get_running_loop()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.setblocking(False)
            s.connect(("127.0.0.1", srv.port))
            for _ in range(6):
                await loop.sock_sendall(s, query().to_wire())
            await eventually(lambda: srv.stats.rate_limited == 4)
            async with asyncio.timeout(2):
                replies = [
                    Message.from_wire(await loop.sock_recv(s, 512)) for _ in range(4)
                ]
        # Two real answers, then every second limited query gets a bare TC.
        assert sum(Flag.TC in r.flags for r in replies) == 2
        assert srv.stats.udp_queries == 2
        # TCP is not limited: the handshake proves the source.
        resp = await tcp_exchange(query(), Server("127.0.0.1", srv.port), 2)
        assert Flag.TC not in resp.flags
    finally:
        await srv.stop(1)
