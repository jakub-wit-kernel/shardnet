# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.common.netutil import free_port
from shardnet.dns.constants import Flag, RRType
from shardnet.dns.message import Message, Question, ResourceRecord
from shardnet.dns.name import Name
from shardnet.dns.transport import (
    QueryError,
    QueryTimeoutError,
    Server,
    exchange,
    new_query_id,
    tcp_exchange,
    udp_exchange,
)

from .fakes import FakeUpstream, Received, Reply, answer

WWW = Name.from_text("www.example.com.")


def query(rrtype: int = RRType.A, name: Name = WWW) -> Message:
    return Message(id=new_query_id(), flags=Flag.RD, questions=[Question(name, rrtype)])


async def test_udp_exchange() -> None:
    async with FakeUpstream(answer("www.example.com. 60 IN A 192.0.2.1")) as up:
        resp = await udp_exchange(query(), up.server, 2)
    assert [rr.to_text() for rr in resp.answer] == [
        "www.example.com.\t60\tIN\tA\t192.0.2.1"
    ]
    assert up.received[0].transport == "udp"


async def test_tcp_exchange() -> None:
    async with FakeUpstream(answer("www.example.com. 60 IN A 192.0.2.1")) as up:
        resp = await tcp_exchange(query(), up.server, 2)
    assert len(resp.answer) == 1
    assert up.received[0].transport == "tcp"


async def test_truncated_udp_falls_back_to_tcp() -> None:
    def script(rx: Received) -> Reply:
        resp = rx.query.make_response()
        if rx.transport == "udp":
            resp.flags |= Flag.TC
        else:
            resp.answer.append(
                ResourceRecord.from_text("www.example.com. 60 IN A 192.0.2.7")
            )
        return resp

    async with FakeUpstream(script) as up:
        resp = await exchange(query(), up.server, 2)
    assert [rx.transport for rx in up.received] == ["udp", "tcp"]
    assert Flag.TC not in resp.flags
    assert len(resp.answer) == 1


async def test_forced_tcp_skips_udp() -> None:
    async with FakeUpstream(answer()) as up:
        await exchange(query(), up.server, 2, tcp=True)
    assert [rx.transport for rx in up.received] == ["tcp"]


async def test_udp_timeout() -> None:
    async with FakeUpstream(lambda rx: None) as up:
        with pytest.raises(QueryTimeoutError, match="no response"):
            await udp_exchange(query(), up.server, 0.2)


async def test_wrong_id_is_ignored_until_the_real_answer() -> None:
    def script(rx: Received) -> Reply:
        bogus = rx.query.make_response()
        bogus.id = (rx.query.id + 1) % 0x10000
        real = rx.query.make_response()
        real.flags |= Flag.AA
        return [bogus, real]

    async with FakeUpstream(script) as up:
        resp = await udp_exchange(query(), up.server, 2)
    assert Flag.AA in resp.flags


async def test_wrong_question_and_missing_qr_are_ignored() -> None:
    def script(rx: Received) -> Reply:
        other = rx.query.make_response()
        other.questions = [Question(Name.from_text("evil.example."), RRType.A)]
        no_qr = rx.query.make_response()
        no_qr.flags = Flag(0)
        real = rx.query.make_response()
        real.flags |= Flag.AA
        return [other, no_qr, b"\x00garbage", real]

    async with FakeUpstream(script) as up:
        resp = await udp_exchange(query(), up.server, 2)
    assert Flag.AA in resp.flags


async def test_question_case_does_not_matter() -> None:
    def script(rx: Received) -> Reply:
        resp = rx.query.make_response()
        resp.questions = [Question(Name.from_text("WWW.EXAMPLE.COM."), RRType.A)]
        return resp

    async with FakeUpstream(script) as up:
        assert (await udp_exchange(query(), up.server, 2)).questions


async def test_response_from_another_source_is_ignored() -> None:
    def script(rx: Received) -> Reply:
        spoofed = rx.query.make_response()
        spoofed.flags |= Flag.AA  # an attacker's answer, right ID and question
        # Sent synchronously, so it reaches the client before the real one.
        up.spoof(spoofed.to_wire(), rx.addr)
        return rx.query.make_response()

    async with FakeUpstream(script) as up:
        resp = await udp_exchange(query(), up.server, 2)
    assert Flag.AA not in resp.flags


async def test_only_spoofed_responses_time_out() -> None:
    def script(rx: Received) -> Reply:
        up.spoof(rx.query.make_response().to_wire(), rx.addr)
        return None

    async with FakeUpstream(script) as up:
        with pytest.raises(QueryTimeoutError):
            await udp_exchange(query(), up.server, 0.3)


async def test_tcp_mismatched_response_is_an_error() -> None:
    def script(rx: Received) -> Reply:
        resp = rx.query.make_response()
        resp.id ^= 1
        return resp

    async with FakeUpstream(script) as up:
        with pytest.raises(QueryError, match="does not match"):
            await tcp_exchange(query(), up.server, 2)


async def test_tcp_connection_refused() -> None:
    port = free_port()
    with pytest.raises(QueryError):
        await tcp_exchange(query(), Server("127.0.0.1", port), 2)


async def test_tcp_closed_mid_response() -> None:
    async with FakeUpstream(lambda rx: b"\x00") as up:
        # The fake frames b"\x00" as a one-byte message: too short to parse.
        with pytest.raises(QueryError, match="malformed"):
            await tcp_exchange(query(), up.server, 2)


def test_query_ids_vary() -> None:
    assert len({new_query_id() for _ in range(64)}) > 32


def test_server_address_matching() -> None:
    server = Server("127.0.0.1", 53)
    assert server.matches(("127.0.0.1", 53))
    assert not server.matches(("127.0.0.1", 54))
    assert not server.matches(("127.0.0.2", 53))
    assert not server.matches(("not-an-ip", 53))
    v6 = Server("::1", 5353)
    assert v6.matches(("::1", 5353, 0, 0))
    assert str(v6) == "[::1]:5353"
    assert str(server) == "127.0.0.1:53"
