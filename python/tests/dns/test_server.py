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
from shardnet.dns.server import DnsServer, bind_pair, handle_wire
from shardnet.dns.transport import Server, new_query_id, tcp_exchange, udp_exchange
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
        await eventually(lambda: srv.stats.dropped >= 3)
    finally:
        gate.set()
        await srv.stop(1)
    assert srv.stats.dropped == 3


async def tcp_connect(port: int) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    return await asyncio.open_connection("127.0.0.1", port)


async def tcp_send(writer: asyncio.StreamWriter, msg: Message) -> None:
    data = msg.to_wire()
    writer.write(len(data).to_bytes(2, "big") + data)
    await writer.drain()


async def tcp_recv(reader: asyncio.StreamReader) -> Message:
    async with asyncio.timeout(2):
        length = int.from_bytes(await reader.readexactly(2), "big")
        return Message.from_wire(await reader.readexactly(length))


async def test_tcp_answer_is_not_truncated(server: DnsServer) -> None:
    resp = await tcp_exchange(
        query("big.example.com.", RRType.TXT), Server("127.0.0.1", server.port), 2
    )
    assert Flag.TC not in resp.flags
    assert len(resp.answer) == 30


async def test_several_queries_on_one_connection(server: DnsServer) -> None:
    reader, writer = await tcp_connect(server.port)
    try:
        queries = [
            query("www.example.com."),
            query("nope.example.com."),
            query("ns1.example.com."),
        ]
        for q in queries:  # pipelined: all sent before any answer is read
            await tcp_send(writer, q)
        replies = [await tcp_recv(reader) for _ in queries]
    finally:
        writer.close()
    assert [r.id for r in replies] == [q.id for q in queries]
    assert [r.rcode for r in replies] == [Rcode.NOERROR, Rcode.NXDOMAIN, Rcode.NOERROR]


async def test_tcp_formerr_keeps_the_connection(server: DnsServer) -> None:
    reader, writer = await tcp_connect(server.port)
    try:
        bad = bytes.fromhex("0007 0000 0001 0000 0000 0000") + b"\x03ab"
        writer.write(len(bad).to_bytes(2, "big") + bad)
        assert (await tcp_recv(reader)).rcode == Rcode.FORMERR
        await tcp_send(writer, query("www.example.com."))
        assert len((await tcp_recv(reader)).answer) == 1
    finally:
        writer.close()


async def test_tcp_runt_message_closes_the_connection(server: DnsServer) -> None:
    reader, writer = await tcp_connect(server.port)
    try:
        writer.write(b"\x00\x03abc")
        async with asyncio.timeout(2):
            assert await reader.read() == b""
    finally:
        writer.close()


async def test_idle_tcp_connection_is_closed() -> None:
    srv = DnsServer(make_authority(), "127.0.0.1", 0, tcp_idle_timeout=0.2)
    await srv.start()
    try:
        reader, writer = await tcp_connect(srv.port)
        writer.write(b"\x00\x40partial")  # a length prefix and then a stall
        async with asyncio.timeout(2):
            assert await reader.read() == b""
        writer.close()
    finally:
        await srv.stop(1)


async def test_tcp_connection_limit() -> None:
    srv = DnsServer(make_authority(), "127.0.0.1", 0, max_connections=1)
    await srv.start()
    try:
        r1, w1 = await tcp_connect(srv.port)
        await tcp_send(w1, query("www.example.com."))
        await tcp_recv(r1)  # the first connection is being served
        r2, w2 = await tcp_connect(srv.port)
        async with asyncio.timeout(2):
            assert await r2.read() == b""
        assert srv.stats.dropped == 1
        w1.close()
        w2.close()
    finally:
        await srv.stop(1)


async def test_stop_drains_queries_in_flight() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    class Slow:
        async def resolve(self, query: Message) -> Message:
            started.set()
            await release.wait()
            return query.make_response()

    srv = DnsServer(Slow(), "127.0.0.1", 0)
    await srv.start()
    reader, writer = await tcp_connect(srv.port)
    q = query("www.example.com.")
    await tcp_send(writer, q)
    await started.wait()
    stopping = asyncio.ensure_future(srv.stop(5))
    release.set()
    reply = await tcp_recv(reader)
    await stopping
    writer.close()
    assert reply.id == q.id


async def test_stop_cancels_queries_after_the_drain_period() -> None:
    started = asyncio.Event()

    class Stuck:
        async def resolve(self, query: Message) -> Message:
            started.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    srv = DnsServer(Stuck(), "127.0.0.1", 0)
    await srv.start()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.sendto(query("www.example.com.").to_wire(), ("127.0.0.1", srv.port))
        await started.wait()
    async with asyncio.timeout(2):
        await srv.stop(0.05)


async def test_udp_and_tcp_share_the_port(server: DnsServer) -> None:
    target = Server("127.0.0.1", server.port)
    udp = await udp_exchange(query("www.example.com."), target, 2)
    tcp = await tcp_exchange(query("www.example.com."), target, 2)
    assert udp.answer == tcp.answer


async def test_stats_count_queries_rcodes_and_truncation(server: DnsServer) -> None:
    target = Server("127.0.0.1", server.port)
    await udp_exchange(query("www.example.com."), target, 2)
    await udp_exchange(query("nope.example.com."), target, 2)
    await raw_udp(server.port, query("big.example.com.", RRType.TXT).to_wire())
    await tcp_exchange(query("www.example.org."), target, 2)
    stray = query("www.example.com.")
    stray.flags |= Flag.QR
    await raw_udp(server.port, stray.to_wire(), query("www.example.com.").to_wire())
    stats = server.stats.to_dict()
    assert stats == {
        "udp_queries": 5,
        "tcp_queries": 1,
        "truncated": 1,
        "unanswered": 1,
        "dropped": 0,
        "rate_limited": 0,
        "rcodes": {"NOERROR": 3, "NXDOMAIN": 1, "REFUSED": 1},
    }


async def test_failed_start_releases_both_sockets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import shardnet.dns.server as server_module

    opened: list[socket.socket] = []
    real_bind_tcp = server_module.bind_tcp
    real_bind_udp = server_module.bind_udp

    def track(bind):  # type: ignore[no-untyped-def]
        def wrapper(*args, **kwargs):  # type: ignore[no-untyped-def]
            sock = bind(*args, **kwargs)
            opened.append(sock)
            return sock

        return wrapper

    async def refuse(*args: object, **kwargs: object) -> None:
        raise OSError("no TCP for you")

    monkeypatch.setattr(server_module, "bind_tcp", track(real_bind_tcp))
    monkeypatch.setattr(server_module, "bind_udp", track(real_bind_udp))
    monkeypatch.setattr(server_module.asyncio, "start_server", refuse)
    srv = DnsServer(make_authority(), "127.0.0.1", 0)
    with pytest.raises(OSError, match="no TCP"):
        await srv.start()
    assert len(opened) == 2
    assert all(sock.fileno() == -1 for sock in opened)


def test_bind_pair_shares_the_port() -> None:
    tcp_sock, udp_sock = bind_pair("127.0.0.1", 0)
    with tcp_sock, udp_sock:
        assert tcp_sock.getsockname() == udp_sock.getsockname()
        assert tcp_sock.type == socket.SOCK_STREAM
        assert udp_sock.type == socket.SOCK_DGRAM


def test_bind_pair_retries_when_the_udp_port_is_taken(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import shardnet.dns.server as server_module

    real_bind_udp = server_module.bind_udp
    calls = []

    def flaky(host: str, port: int) -> socket.socket:
        calls.append(port)
        if len(calls) < 3:
            raise OSError("address in use")
        return real_bind_udp(host, port)

    monkeypatch.setattr(server_module, "bind_udp", flaky)
    tcp_sock, udp_sock = bind_pair("127.0.0.1", 0)
    tcp_sock.close()
    udp_sock.close()
    assert len(calls) == 3
    monkeypatch.setattr(
        server_module, "bind_udp", lambda h, p: (_ for _ in ()).throw(OSError("busy"))
    )
    with pytest.raises(OSError, match="busy"):
        bind_pair("127.0.0.1", 0)
