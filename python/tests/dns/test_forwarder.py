# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from shardnet.dns.cache import Cache
from shardnet.dns.constants import Flag, Rcode, RRType
from shardnet.dns.forwarder import Forwarder, mix_case
from shardnet.dns.message import Edns, Message, Question, ResourceRecord
from shardnet.dns.name import Name
from shardnet.dns.server import DnsServer
from shardnet.dns.transport import Server, new_query_id, udp_exchange

from .fakes import FakeUpstream, Received, Reply, answer

A_RECORD = "www.example.com. 300 IN A 192.0.2.1"
SOA = "example.com. 3600 IN SOA ns1.example.com. host.example.com. 1 2 3 4 120"


class Clock:
    def __init__(self) -> None:
        self.now = 50.0

    def __call__(self) -> float:
        return self.now


def query(name: str = "www.example.com.", rrtype: int = RRType.A) -> Message:
    return Message(
        id=new_query_id(),
        flags=Flag.RD,
        questions=[Question(Name.from_text(name), rrtype)],
    )


@pytest.fixture
async def upstream() -> AsyncIterator[FakeUpstream]:
    async with FakeUpstream(answer(A_RECORD)) as up:
        yield up


async def test_forwards_and_answers_from_the_cache(upstream: FakeUpstream) -> None:
    fwd = Forwarder([upstream.server])
    q = query()
    first = await fwd.resolve(q)
    second = await fwd.resolve(query("WWW.example.com."))
    assert first.id == q.id
    assert first.flags == Flag.QR | Flag.RD | Flag.RA
    assert [rr.to_text() for rr in first.answer] == [A_RECORD.replace(" ", "\t")]
    assert second.answer == first.answer
    assert second.questions[0].name.to_text() == "WWW.example.com."
    assert len(upstream.received) == 1
    assert fwd.cache.hits == 1


async def test_upstream_query_uses_a_fresh_id_and_edns(upstream: FakeUpstream) -> None:
    q = query()
    await Forwarder([upstream.server]).resolve(q)
    sent = upstream.received[0].query
    assert Flag.RD in sent.flags
    assert sent.edns is not None
    assert sent.questions == q.questions


async def test_cached_answers_decay(upstream: FakeUpstream) -> None:
    clock = Clock()
    fwd = Forwarder([upstream.server], cache=Cache(clock=clock))
    await fwd.resolve(query())
    clock.now += 120
    resp = await fwd.resolve(query())
    assert [rr.ttl for rr in resp.answer] == [180]
    clock.now += 180
    resp = await fwd.resolve(query())
    assert [rr.ttl for rr in resp.answer] == [300]
    assert len(upstream.received) == 2


async def test_negative_answers_are_cached() -> None:
    clock = Clock()
    async with FakeUpstream(answer(SOA, rcode=Rcode.NXDOMAIN)) as up:
        fwd = Forwarder([up.server], cache=Cache(clock=clock))
        first = await fwd.resolve(query("nope.example.com."))
        clock.now += 20
        second = await fwd.resolve(query("nope.example.com."))
    assert first.rcode == second.rcode == Rcode.NXDOMAIN
    assert [rr.ttl for rr in second.authority] == [100]
    assert len(up.received) == 1


async def test_failover_on_timeout() -> None:
    async with (
        FakeUpstream(lambda rx: None) as dead,
        FakeUpstream(answer(A_RECORD)) as alive,
    ):
        fwd = Forwarder([dead.server, alive.server], timeout=0.2)
        resp = await fwd.resolve(query())
        assert resp.rcode == Rcode.NOERROR
        assert len(resp.answer) == 1
        # The dead server now ranks last, so the next query skips it.
        await fwd.resolve(query("other.example.com."))
    assert len(dead.received) == 1
    assert len(alive.received) == 2


@pytest.mark.parametrize("rcode", [Rcode.SERVFAIL, Rcode.REFUSED])
async def test_failover_on_error_rcodes(rcode: int) -> None:
    async with (
        FakeUpstream(answer(rcode=rcode)) as bad,
        FakeUpstream(answer(A_RECORD)) as good,
    ):
        resp = await Forwarder([bad.server, good.server]).resolve(query())
    assert resp.rcode == Rcode.NOERROR
    assert (len(bad.received), len(good.received)) == (1, 1)


async def test_servfail_when_every_upstream_fails() -> None:
    clock = Clock()
    async with (
        FakeUpstream(lambda rx: None) as d1,
        FakeUpstream(answer(rcode=Rcode.SERVFAIL)) as d2,
    ):
        fwd = Forwarder(
            [d1.server, d2.server],
            cache=Cache(clock=clock),
            timeout=0.1,
            attempts=2,
            failure_ttl=5,
        )
        resp = await fwd.resolve(query())
        assert resp.rcode == Rcode.SERVFAIL
        assert resp.answer == []
        assert (len(d1.received), len(d2.received)) == (2, 2)
        # The failure is cached briefly, then upstreams are asked again.
        assert (await fwd.resolve(query())).rcode == Rcode.SERVFAIL
        assert len(d2.received) == 2
        clock.now += 5
        await fwd.resolve(query())
        assert len(d2.received) == 4


async def test_failure_caching_can_be_disabled() -> None:
    async with FakeUpstream(answer(rcode=Rcode.SERVFAIL)) as up:
        fwd = Forwarder([up.server], attempts=1, failure_ttl=0)
        await fwd.resolve(query())
        await fwd.resolve(query())
    assert len(up.received) == 2


async def test_total_timeout_bounds_the_retries() -> None:
    async with FakeUpstream(lambda rx: None) as dead:
        fwd = Forwarder([dead.server], timeout=0.1, attempts=50, total_timeout=0.35)
        resp = await fwd.resolve(query())
    assert resp.rcode == Rcode.SERVFAIL
    assert len(dead.received) < 6


async def test_spoofed_and_mismatched_responses_do_not_poison_the_cache() -> None:
    poison = ResourceRecord.from_text("www.example.com. 86400 IN A 6.6.6.6")

    def script(rx: Received) -> Reply:
        forged = rx.query.make_response()
        forged.answer.append(poison)
        upstream.spoof(forged.to_wire(), rx.addr)  # right ID, wrong source
        wrong_id = rx.query.make_response()
        wrong_id.id ^= 0x5A5A
        wrong_id.answer.append(poison)
        wrong_q = rx.query.make_response()
        wrong_q.questions = [Question(Name.from_text("www.example.com."), RRType.AAAA)]
        wrong_q.answer.append(poison)
        return [wrong_id, wrong_q, answer(A_RECORD)(rx)]  # type: ignore[list-item]

    async with FakeUpstream(script) as upstream:
        fwd = Forwarder([upstream.server])
        first = await fwd.resolve(query())
        cached = await fwd.resolve(query())
    for resp in (first, cached):
        assert [rr.rdata.to_text() for rr in resp.answer] == ["192.0.2.1"]


async def test_truncated_upstream_answer_is_retried_over_tcp() -> None:
    def script(rx: Received) -> Reply:
        if rx.transport == "udp":
            return answer(flags=Flag.TC)(rx)
        return answer(A_RECORD)(rx)

    async with FakeUpstream(script) as up:
        resp = await Forwarder([up.server]).resolve(query())
    assert [rx.transport for rx in up.received] == ["udp", "tcp"]
    assert len(resp.answer) == 1


async def test_forwarder_behind_a_real_server(upstream: FakeUpstream) -> None:
    srv = DnsServer(Forwarder([upstream.server]), "127.0.0.1", 0)
    await srv.start()
    try:
        q = query()
        q.edns = Edns()
        resp = await udp_exchange(q, Server("127.0.0.1", srv.port), 2)
    finally:
        await srv.stop(1)
    assert Flag.RA in resp.flags
    assert Flag.AA not in resp.flags
    assert len(resp.answer) == 1


def test_attempts_must_be_positive() -> None:
    with pytest.raises(ValueError, match="attempts"):
        Forwarder([Server("127.0.0.1")], attempts=0)


async def test_identical_queries_in_flight_are_coalesced() -> None:
    release = asyncio.Event()

    async def script(rx: Received) -> Reply:
        await release.wait()
        return answer(A_RECORD)(rx)

    async with FakeUpstream(script) as up:
        fwd = Forwarder([up.server])
        waiters = [
            asyncio.ensure_future(fwd.resolve(query(name)))
            for name in ("www.example.com.", "WWW.example.com.", "www.EXAMPLE.com.")
        ]
        other = asyncio.ensure_future(fwd.resolve(query(rrtype=RRType.AAAA)))
        await up.wait_for_queries(2)
        release.set()
        replies = await asyncio.gather(*waiters, other)
    assert len(up.received) == 2  # one per distinct question
    assert fwd.coalesced == 2
    assert [len(r.answer) for r in replies[:3]] == [1, 1, 1]
    # Each client still gets its own ID and spelling of the question.
    assert [r.questions[0].name.to_text() for r in replies[:3]] == [
        "www.example.com.",
        "WWW.example.com.",
        "www.EXAMPLE.com.",
    ]


async def test_cancelled_waiter_does_not_cancel_the_shared_lookup() -> None:
    release = asyncio.Event()

    async def script(rx: Received) -> Reply:
        await release.wait()
        return answer(A_RECORD)(rx)

    async with FakeUpstream(script) as up:
        fwd = Forwarder([up.server])
        quitter = asyncio.ensure_future(fwd.resolve(query()))
        stayer = asyncio.ensure_future(fwd.resolve(query()))
        await up.wait_for_queries(1)
        quitter.cancel()
        release.set()
        resp = await stayer
    assert len(resp.answer) == 1
    assert quitter.cancelled()


async def test_close_cancels_lookups_in_flight() -> None:
    async with FakeUpstream(lambda rx: None) as up:
        fwd = Forwarder([up.server], timeout=30, total_timeout=30)
        waiter = asyncio.ensure_future(fwd.resolve(query()))
        await up.wait_for_queries(1)
        await fwd.close()
        with pytest.raises(asyncio.CancelledError):
            await waiter


LONG = "thequickbrownfoxjumps.overthelazydog.example.com."


def test_mix_case_only_flips_letters() -> None:
    name = Name.from_text("a-1.B_2.example.")
    mixed = {mix_case(name).to_text() for _ in range(64)}
    assert all(Name.from_text(m) == name for m in mixed)
    assert all(m.replace("A", "a").replace("b", "B")[:8] == "a-1.B_2." for m in mixed)
    assert len({mix_case(Name.from_text(LONG)).to_text() for _ in range(8)}) > 1


async def test_0x20_requires_the_exact_case_back() -> None:
    record = LONG + " 60 IN A 192.0.2.1"
    async with FakeUpstream(answer(record)) as echoing:
        fwd = Forwarder([echoing.server], randomize_case=True)
        resp = await fwd.resolve(query(LONG))
    sent = echoing.received[0].query.questions[0].name
    assert sent == Name.from_text(LONG)
    assert sent.labels != Name.from_text(LONG).labels  # p(all lower) = 2**-40
    assert len(resp.answer) == 1


async def test_0x20_restores_the_client_spelling() -> None:
    def script(rx: Received) -> Reply:
        resp = rx.query.make_response()
        q = rx.query.questions[0]
        resp.answer.append(ResourceRecord.from_text(f"{q.name} 60 IN A 192.0.2.1"))
        return resp

    async with FakeUpstream(script) as up:
        resp = await Forwarder([up.server], randomize_case=True).resolve(query(LONG))
    assert resp.answer[0].name.to_text() == LONG


async def test_0x20_ignores_an_answer_in_the_wrong_case() -> None:
    def lowercasing(rx: Received) -> Reply:
        resp = answer(LONG + " 60 IN A 192.0.2.1")(rx)
        assert isinstance(resp, Message)
        resp.questions = [Question(Name.from_text(LONG), RRType.A)]
        return resp

    async with FakeUpstream(lowercasing) as up:
        fwd = Forwarder([up.server], randomize_case=True, timeout=0.2, attempts=1)
        resp = await fwd.resolve(query(LONG))
    assert resp.rcode == Rcode.SERVFAIL
