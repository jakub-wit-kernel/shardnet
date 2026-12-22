# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import ipaddress

import pytest

from shardnet.dns.authority import Authority
from shardnet.dns.client import NoAnswerError, NXDomainError, ResolveError, StubResolver
from shardnet.dns.constants import Flag, Rcode, RRType
from shardnet.dns.name import Name
from shardnet.dns.rdata import AAAA, MX, A
from shardnet.dns.server import DnsServer
from shardnet.dns.transport import QueryTimeoutError, Server
from shardnet.dns.zone import Zone
from shardnet.dns.zonefile import parse_zone_text

from .fakes import FakeUpstream, Received, Reply, answer

ZONE = """\
$ORIGIN example.com.
$TTL 300
@     SOA ns1 hostmaster 1 2 3 4 60
@     NS  ns1
@     MX  10 mail
ns1   A   192.0.2.53
mail  A   192.0.2.25
www   A   192.0.2.1
www   AAAA 2001:db8::1
web   CNAME www
""" + "".join(f'big TXT "{i:02d}{"t" * 100}"\n' for i in range(20))


async def start_server() -> DnsServer:
    records = parse_zone_text(ZONE)
    srv = DnsServer(
        Authority([Zone.from_records(Name.from_text("example.com."), records)]),
        "127.0.0.1",
        0,
    )
    await srv.start()
    return srv


async def test_resolve_typed_records() -> None:
    srv = await start_server()
    try:
        resolver = StubResolver([Server("127.0.0.1", srv.port)])
        a = await resolver.resolve("www.example.com")
        aaaa = await resolver.resolve("www.example.com", "AAAA")
        mx = await resolver.resolve(Name.from_text("example.com."), RRType.MX)
    finally:
        await srv.stop(1)
    assert list(a) == [A(ipaddress.IPv4Address("192.0.2.1"))]
    assert a.ttl == 300
    assert len(a) == 1
    assert isinstance(aaaa.rdatas[0], AAAA)
    assert mx.rdatas == [MX(10, Name.from_text("mail.example.com."))]


async def test_resolve_follows_cnames() -> None:
    srv = await start_server()
    try:
        answer_ = await StubResolver([Server("127.0.0.1", srv.port)]).resolve(
            "web.example.com"
        )
        cname = await StubResolver([Server("127.0.0.1", srv.port)]).resolve(
            "web.example.com", "CNAME"
        )
    finally:
        await srv.stop(1)
    assert answer_.canonical_name == Name.from_text("www.example.com.")
    assert [str(r.address) for r in answer_.rdatas if isinstance(r, A)] == ["192.0.2.1"]
    assert cname.canonical_name == Name.from_text("web.example.com.")


async def test_negative_outcomes_raise() -> None:
    srv = await start_server()
    resolver = StubResolver([Server("127.0.0.1", srv.port)])
    try:
        with pytest.raises(NXDomainError, match="no such name") as nx:
            await resolver.resolve("nope.example.com")
        with pytest.raises(NoAnswerError):
            await resolver.resolve("www.example.com", "TXT")
        with pytest.raises(ResolveError, match="REFUSED"):
            await resolver.resolve("www.example.org")
    finally:
        await srv.stop(1)
    assert nx.value.response is not None
    assert nx.value.response.authority[0].rrtype == RRType.SOA


async def test_truncation_falls_back_to_tcp() -> None:
    srv = await start_server()
    try:
        resolver = StubResolver([Server("127.0.0.1", srv.port)], edns_payload=None)
        answer_ = await resolver.resolve("big.example.com", "TXT")
    finally:
        await srv.stop(1)
    assert len(answer_) == 20


async def test_forced_tcp() -> None:
    async with FakeUpstream(answer("www.example.com. 60 IN A 192.0.2.1")) as up:
        await StubResolver([up.server], tcp=True).resolve("www.example.com")
    assert [rx.transport for rx in up.received] == ["tcp"]


async def test_retries_then_times_out() -> None:
    async with FakeUpstream(lambda rx: None) as up:
        resolver = StubResolver([up.server], timeout=0.1, attempts=3)
        with pytest.raises(QueryTimeoutError):
            await resolver.query("www.example.com")
    assert len(up.received) == 3
    assert len({rx.query.id for rx in up.received}) > 1


async def test_next_server_after_timeout_or_servfail() -> None:
    async with (
        FakeUpstream(lambda rx: None) as silent,
        FakeUpstream(answer(rcode=Rcode.SERVFAIL)) as failing,
        FakeUpstream(answer("www.example.com. 60 IN A 192.0.2.1")) as good,
    ):
        resolver = StubResolver(
            [silent.server, failing.server, good.server], timeout=0.5
        )
        result = await resolver.resolve("www.example.com")
    assert len(result) == 1


async def test_error_response_returned_when_nothing_better() -> None:
    def script(rx: Received) -> Reply:
        return answer(rcode=Rcode.SERVFAIL)(rx)

    async with FakeUpstream(script) as up:
        resolver = StubResolver([up.server], attempts=2)
        response = await resolver.query("www.example.com")
        with pytest.raises(ResolveError, match="SERVFAIL"):
            await resolver.resolve("www.example.com")
    assert response.rcode == Rcode.SERVFAIL
    assert Flag.QR in response.flags
    assert len(up.received) == 4


def test_constructor_checks() -> None:
    with pytest.raises(ValueError, match="at least one server"):
        StubResolver([])
    with pytest.raises(ValueError, match="attempts"):
        StubResolver([Server("127.0.0.1")], attempts=0)
