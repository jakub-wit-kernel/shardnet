# SPDX-License-Identifier: Apache-2.0
"""Every authoritative answer case, checked end to end over UDP and TCP."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from shardnet.dns.authority import Authority
from shardnet.dns.constants import Flag, Rcode, RRType
from shardnet.dns.message import Edns, Message, Question
from shardnet.dns.name import Name
from shardnet.dns.server import DnsServer
from shardnet.dns.transport import Server, exchange, new_query_id, udp_exchange
from shardnet.dns.zone import Zone
from shardnet.dns.zonefile import parse_zone_text

PARENT = (
    """\
$ORIGIN example.com.
$TTL 3600
@          SOA ns1 hostmaster 2026122201 7200 900 604800 120
@          NS  ns1
ns1        A   192.0.2.53
www        A   192.0.2.1
alias      CNAME www
loop-a     CNAME loop-b
loop-b     CNAME loop-a
*.wild     A   192.0.2.99
deep.ent.x TXT "below an empty non-terminal"
child      NS  ns.child
ns.child   A   192.0.2.77
big        TXT "{payload}"
""".format(payload="z" * 200)
    + "".join(f'big TXT "{i:03d}{"y" * 120}"\n' for i in range(12))
)

SUB = """\
$ORIGIN sub.example.com.
$TTL 60
@   SOA ns1 hostmaster 1 1 1 1 30
@   NS  ns1
ns1 A   192.0.2.54
"""


def zone(text: str) -> Zone:
    records = parse_zone_text(text)
    soa = next(rr for rr in records if rr.rrtype == RRType.SOA)
    built = Zone.from_records(soa.name, records)
    built.check()
    return built


@pytest.fixture
async def target() -> AsyncIterator[Server]:
    srv = DnsServer(Authority([zone(PARENT), zone(SUB)]), "127.0.0.1", 0)
    await srv.start()
    yield Server("127.0.0.1", srv.port)
    await srv.stop(1)


async def ask(server: Server, name: str, rrtype: int, transport: str) -> Message:
    query = Message(
        id=new_query_id(), questions=[Question(Name.from_text(name), rrtype)]
    )
    return await exchange(query, server, 2, tcp=transport == "tcp")


def types(records: list[object]) -> list[int]:
    return [rr.rrtype for rr in records]  # type: ignore[attr-defined]


@pytest.fixture(params=["udp", "tcp"])
def transport(request: pytest.FixtureRequest) -> str:
    return str(request.param)


async def test_positive_answer(target: Server, transport: str) -> None:
    resp = await ask(target, "WWW.example.com.", RRType.A, transport)
    assert (resp.rcode, Flag.AA in resp.flags) == (Rcode.NOERROR, True)
    assert resp.answer[0].rdata.to_text() == "192.0.2.1"
    assert resp.questions[0].name.to_text() == "WWW.example.com."


async def test_nxdomain(target: Server, transport: str) -> None:
    resp = await ask(target, "missing.example.com.", RRType.A, transport)
    assert resp.rcode == Rcode.NXDOMAIN
    assert Flag.AA in resp.flags
    assert types(resp.authority) == [RRType.SOA]
    assert resp.authority[0].ttl == 120


async def test_nodata(target: Server, transport: str) -> None:
    resp = await ask(target, "www.example.com.", RRType.AAAA, transport)
    assert (resp.rcode, resp.answer) == (Rcode.NOERROR, [])
    assert types(resp.authority) == [RRType.SOA]


async def test_empty_non_terminal(target: Server, transport: str) -> None:
    resp = await ask(target, "ent.x.example.com.", RRType.A, transport)
    assert (resp.rcode, resp.answer) == (Rcode.NOERROR, [])
    assert types(resp.authority) == [RRType.SOA]


async def test_cname_chain(target: Server, transport: str) -> None:
    resp = await ask(target, "alias.example.com.", RRType.A, transport)
    assert types(resp.answer) == [RRType.CNAME, RRType.A]


async def test_cname_loop(target: Server, transport: str) -> None:
    resp = await ask(target, "loop-a.example.com.", RRType.A, transport)
    assert resp.rcode == Rcode.NOERROR
    assert types(resp.answer) == [RRType.CNAME, RRType.CNAME]


async def test_wildcard(target: Server, transport: str) -> None:
    resp = await ask(target, "anything.wild.example.com.", RRType.A, transport)
    assert resp.answer[0].name.to_text() == "anything.wild.example.com."
    assert Flag.AA in resp.flags


async def test_referral(target: Server, transport: str) -> None:
    resp = await ask(target, "host.child.example.com.", RRType.A, transport)
    assert Flag.AA not in resp.flags
    assert resp.answer == []
    assert types(resp.authority) == [RRType.NS]
    assert [rr.to_text() for rr in resp.additional] == [
        "ns.child.example.com.\t3600\tIN\tA\t192.0.2.77"
    ]


async def test_longest_zone_match(target: Server, transport: str) -> None:
    resp = await ask(target, "ns1.sub.example.com.", RRType.A, transport)
    assert resp.answer[0].rdata.to_text() == "192.0.2.54"


async def test_refused_outside_zones(target: Server, transport: str) -> None:
    resp = await ask(target, "www.example.org.", RRType.A, transport)
    assert resp.rcode == Rcode.REFUSED


async def test_truncated_udp_then_tcp_retry(target: Server) -> None:
    query = Message(
        id=new_query_id(),
        questions=[Question(Name.from_text("big.example.com."), RRType.TXT)],
    )
    truncated = await udp_exchange(query, target, 2)
    assert Flag.TC in truncated.flags
    assert truncated.answer == []
    full = await exchange(query, target, 2)
    assert Flag.TC not in full.flags
    assert len(full.answer) == 13


async def test_edns_client_gets_more_over_udp(target: Server) -> None:
    query = Message(
        id=new_query_id(),
        questions=[Question(Name.from_text("example.com."), RRType.SOA)],
        edns=Edns(payload=1232),
    )
    resp = await udp_exchange(query, target, 2)
    assert resp.edns is not None
    assert types(resp.answer) == [RRType.SOA]
