# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncIterator

import pytest

from shardnet.dns.authority import Authority
from shardnet.dns.constants import Flag, Opcode, Rcode, RRType
from shardnet.dns.message import Edns, Message, Question
from shardnet.dns.name import Name
from shardnet.dns.server import DnsServer, handle_wire
from shardnet.dns.transport import Server, new_query_id, udp_exchange
from shardnet.dns.zone import Zone
from shardnet.dns.zonefile import parse_zone_text

from .fakes import eventually

ORIGIN = Name.from_text("example.com.")

ZONE = """\
$TTL 3600
@     SOA ns1 hostmaster 1 7200 900 604800 300
@     NS  ns1
ns1   A   192.0.2.53
www   A   192.0.2.1
""" + "".join(f'big TXT "{i:02d}{"x" * 60}"\n' for i in range(30))


def make_authority() -> Authority:
    return Authority([Zone.from_records(ORIGIN, parse_zone_text(ZONE, ORIGIN))])


@pytest.fixture
async def server() -> AsyncIterator[DnsServer]:
    srv = DnsServer(make_authority(), "127.0.0.1", 0)
    await srv.start()
    yield srv
    await srv.stop(1)


def query(name: str, rrtype: int = RRType.A, edns: Edns | None = None) -> Message:
    return Message(
        id=new_query_id(),
        flags=Flag.RD,
        questions=[Question(Name.from_text(name), rrtype)],
        edns=edns,
    )


async def raw_udp(port: int, *packets: bytes) -> bytes:
    """Send packets from one socket and return the first reply."""
    loop = asyncio.get_running_loop()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.setblocking(False)
        s.connect(("127.0.0.1", port))
        for packet in packets:
            await loop.sock_sendall(s, packet)
        async with asyncio.timeout(2):
            return await loop.sock_recv(s, 65535)


async def test_udp_answer(server: DnsServer) -> None:
    resp = await udp_exchange(
        query("www.example.com."), Server("127.0.0.1", server.port), 2
    )
    assert Flag.AA in resp.flags
    assert [rr.to_text() for rr in resp.answer] == [
        "www.example.com.\t3600\tIN\tA\t192.0.2.1"
    ]


async def test_malformed_query_gets_formerr(server: DnsServer) -> None:
    bad = bytes.fromhex("abcd 0100 0001 0000 0000 0000") + b"\x07example"
    resp = Message.from_wire(await raw_udp(server.port, bad))
    assert resp.id == 0xABCD
    assert resp.rcode == Rcode.FORMERR
    assert resp.flags == Flag.QR | Flag.RD
    assert resp.questions == []


async def test_responses_and_runts_are_ignored(server: DnsServer) -> None:
    stray = query("www.example.com.")
    stray.flags |= Flag.QR
    good = query("www.example.com.")
    reply = await raw_udp(server.port, b"\x00" * 5, stray.to_wire(), good.to_wire())
    assert Message.from_wire(reply).id == good.id


async def test_malformed_response_is_not_answered(server: DnsServer) -> None:
    bad_response = bytes.fromhex("0001 8100 0001 0000 0000 0000") + b"\xc0"
    good = query("www.example.com.")
    reply = await raw_udp(server.port, bad_response, good.to_wire())
    assert Message.from_wire(reply).id == good.id


@pytest.mark.parametrize(
    "opcode", [Opcode.IQUERY, Opcode.STATUS, Opcode.NOTIFY, Opcode.UPDATE, 15]
)
async def test_unsupported_opcodes_get_notimp(server: DnsServer, opcode: int) -> None:
    msg = query("www.example.com.")
    msg.opcode = opcode
    resp = Message.from_wire(await raw_udp(server.port, msg.to_wire()))
    assert resp.rcode == Rcode.NOTIMP
    assert resp.opcode == opcode


@pytest.mark.parametrize("count", [0, 2])
async def test_question_count_must_be_one(server: DnsServer, count: int) -> None:
    msg = query("www.example.com.")
    msg.questions = msg.questions * count
    resp = Message.from_wire(await raw_udp(server.port, msg.to_wire()))
    assert resp.rcode == Rcode.FORMERR


async def test_unknown_edns_version_gets_badvers(server: DnsServer) -> None:
    msg = query("www.example.com.", edns=Edns(version=1))
    resp = Message.from_wire(await raw_udp(server.port, msg.to_wire()))
    assert resp.rcode == Rcode.BADVERS
    assert resp.edns is not None
    assert resp.edns.version == 0


@pytest.mark.parametrize("rrtype", [RRType.AXFR, RRType.IXFR])
async def test_zone_transfers_are_refused(server: DnsServer, rrtype: int) -> None:
    msg = query("example.com.", rrtype)
    resp = Message.from_wire(await raw_udp(server.port, msg.to_wire()))
    assert resp.rcode == Rcode.REFUSED


async def test_plain_udp_is_limited_to_512_bytes(server: DnsServer) -> None:
    data = await raw_udp(server.port, query("big.example.com.", RRType.TXT).to_wire())
    assert len(data) <= 512
    resp = Message.from_wire(data)
    assert Flag.TC in resp.flags
    assert resp.answer == []


async def test_edns_raises_the_limit_to_the_smaller_payload(server: DnsServer) -> None:
    msg = query("big.example.com.", RRType.TXT, edns=Edns(payload=4096, dnssec_ok=True))
    data = await raw_udp(server.port, msg.to_wire())
    resp = Message.from_wire(data)
    # 30 records of ~76 bytes need ~2.3 KB: more than our 1232-byte maximum.
    assert len(data) <= 1232
    assert Flag.TC in resp.flags
    assert resp.edns == Edns(payload=1232, dnssec_ok=True)


async def test_edns_payload_below_512_counts_as_512(server: DnsServer) -> None:
    msg = query("www.example.com.", edns=Edns(payload=100))
    resp = Message.from_wire(await raw_udp(server.port, msg.to_wire()))
    assert len(resp.answer) == 1


async def test_large_udp_payload_fits_everything() -> None:
    srv = DnsServer(make_authority(), "127.0.0.1", 0, udp_payload=4096)
    await srv.start()
    try:
        msg = query("big.example.com.", RRType.TXT, edns=Edns(payload=4096))
        resp = Message.from_wire(await raw_udp(srv.port, msg.to_wire()))
    finally:
        await srv.stop(1)
    assert Flag.TC not in resp.flags
    assert len(resp.answer) == 30


class Exploding:
    async def resolve(self, query: Message) -> Message:
        raise RuntimeError("boom")


async def test_handler_failure_is_servfail() -> None:
    data = await handle_wire(
        Exploding(), query("www.example.com.").to_wire(), tcp=False
    )
    assert data is not None
    assert Message.from_wire(data).rcode == Rcode.SERVFAIL


async def test_server_drops_queries_over_the_pending_limit() -> None:
    gate = asyncio.Event()

    class Slow:
        async def resolve(self, query: Message) -> Message:
            await gate.wait()
            return query.make_response()

    srv = DnsServer(Slow(), "127.0.0.1", 0, max_pending=2)
    await srv.start()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            for _ in range(5):
                s.sendto(query("www.example.com.").to_wire(), ("127.0.0.1", srv.port))
        await eventually(lambda: srv.dropped >= 3)
    finally:
        gate.set()
        await srv.stop(1)
    assert srv.dropped == 3
