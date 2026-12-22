# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.cache import Cache
from shardnet.dns.constants import Flag, Rcode, RRType
from shardnet.dns.message import Message, Question, ResourceRecord
from shardnet.dns.name import Name


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


def question(name: str = "www.example.com.", rrtype: int = RRType.A) -> Question:
    return Question(Name.from_text(name), rrtype)


def response(
    *records: str, rcode: int = Rcode.NOERROR, q: Question | None = None
) -> Message:
    msg = Message(flags=Flag.QR | Flag.RA, rcode=rcode, questions=[q or question()])
    for text in records:
        rr = ResourceRecord.from_text(text)
        (msg.authority if rr.rrtype == RRType.SOA else msg.answer).append(rr)
    return msg


@pytest.fixture
def clock() -> Clock:
    return Clock()


def test_hit_decays_ttls(clock: Clock) -> None:
    cache = Cache(clock=clock)
    assert cache.put(question(), response("www.example.com. 300 IN A 192.0.2.1"))
    clock.now += 100.7
    hit = cache.get(question())
    assert hit is not None
    assert hit.rcode == Rcode.NOERROR
    assert [rr.ttl for rr in hit.answer] == [200]
    assert (cache.hits, cache.misses) == (1, 0)


def test_entry_expires_with_its_smallest_ttl(clock: Clock) -> None:
    cache = Cache(clock=clock)
    cache.put(
        question(),
        response(
            "www.example.com. 300 IN CNAME web.example.com.",
            "web.example.com. 30 IN A 192.0.2.1",
        ),
    )
    clock.now += 29
    hit = cache.get(question())
    assert hit is not None
    assert [rr.ttl for rr in hit.answer] == [1, 1]
    clock.now += 1
    assert cache.get(question()) is None
    assert len(cache) == 0
    assert cache.misses == 1


def test_lookup_ignores_case(clock: Clock) -> None:
    cache = Cache(clock=clock)
    cache.put(question(), response("www.example.com. 60 IN A 192.0.2.1"))
    assert cache.get(question("WWW.EXAMPLE.com.")) is not None
    assert cache.get(question(rrtype=RRType.AAAA)) is None


def test_ttl_caps(clock: Clock) -> None:
    cache = Cache(min_ttl=60, max_ttl=600, clock=clock)
    cache.put(question("a.example."), response("a.example. 5 IN A 192.0.2.1"))
    cache.put(question("b.example."), response("b.example. 86400 IN A 192.0.2.2"))
    low = cache.get(question("a.example."))
    high = cache.get(question("b.example."))
    assert low is not None
    assert high is not None
    assert low.answer[0].ttl == 60
    assert high.answer[0].ttl == 600
    clock.now += 600
    assert cache.get(question("b.example.")) is None


def test_bad_caps() -> None:
    with pytest.raises(ValueError, match="min_ttl"):
        Cache(min_ttl=10, max_ttl=5)


@pytest.mark.parametrize(
    "msg",
    [
        response("www.example.com. 0 IN A 192.0.2.1"),
        response(rcode=Rcode.SERVFAIL),
        response(rcode=Rcode.NXDOMAIN),  # negative without an SOA
        response("example.com. 60 IN NS ns.example.com."),  # a referral
        response("www.example.com. 60 IN A 192.0.2.1", rcode=Rcode.REFUSED),
    ],
)
def test_uncacheable_responses(clock: Clock, msg: Message) -> None:
    cache = Cache(clock=clock)
    assert not cache.put(question(), msg)
    assert len(cache) == 0


def test_truncated_responses_are_not_cached(clock: Clock) -> None:
    msg = response("www.example.com. 60 IN A 192.0.2.1")
    msg.flags |= Flag.TC
    assert not Cache(clock=clock).put(question(), msg)


def test_additional_section_is_not_cached(clock: Clock) -> None:
    cache = Cache(clock=clock)
    msg = response("www.example.com. 60 IN A 192.0.2.1")
    msg.additional.append(ResourceRecord.from_text("evil.example. 60 IN A 6.6.6.6"))
    cache.put(question(), msg)
    hit = cache.get(question())
    assert hit is not None
    assert hit.authority == []
    assert cache.get(question("evil.example.")) is None


def test_clear(clock: Clock) -> None:
    cache = Cache(clock=clock)
    cache.put(question(), response("www.example.com. 60 IN A 192.0.2.1"))
    cache.clear()
    assert cache.get(question()) is None


SOA_TEXT = (
    "example.com. 3600 IN SOA ns1.example.com. host.example.com. 1 2 3 4 {minimum}"
)


def test_nxdomain_is_cached_for_the_soa_minimum(clock: Clock) -> None:
    cache = Cache(clock=clock)
    q = question("nope.example.com.")
    assert cache.put(
        q, response(SOA_TEXT.format(minimum=300), rcode=Rcode.NXDOMAIN, q=q)
    )
    clock.now += 100
    hit = cache.get(q)
    assert hit is not None
    assert hit.rcode == Rcode.NXDOMAIN
    assert hit.answer == []
    assert [(rr.rrtype, rr.ttl) for rr in hit.authority] == [(RRType.SOA, 200)]
    clock.now += 200
    assert cache.get(q) is None


def test_negative_ttl_uses_the_smaller_of_soa_ttl_and_minimum(clock: Clock) -> None:
    cache = Cache(clock=clock)
    soa = "example.com. 30 IN SOA ns1.example.com. host.example.com. 1 2 3 4 900"
    cache.put(question(), response(soa, rcode=Rcode.NXDOMAIN))
    hit = cache.get(question())
    assert hit is not None
    assert hit.authority[0].ttl == 30


def test_negative_ttl_cap(clock: Clock) -> None:
    cache = Cache(max_negative_ttl=10, clock=clock)
    cache.put(question(), response(SOA_TEXT.format(minimum=300), rcode=Rcode.NXDOMAIN))
    clock.now += 10
    assert cache.get(question()) is None


def test_nodata_is_cached(clock: Clock) -> None:
    cache = Cache(clock=clock)
    q = question(rrtype=RRType.AAAA)
    assert cache.put(q, response(SOA_TEXT.format(minimum=60), q=q))
    hit = cache.get(q)
    assert hit is not None
    assert (hit.rcode, hit.answer) == (Rcode.NOERROR, [])
    assert hit.authority[0].ttl == 60


def test_cname_to_nodata_keeps_the_chain(clock: Clock) -> None:
    cache = Cache(clock=clock)
    q = question(rrtype=RRType.AAAA)
    msg = response(
        "www.example.com. 600 IN CNAME web.example.com.",
        SOA_TEXT.format(minimum=60),
        q=q,
    )
    assert cache.put(q, msg)
    hit = cache.get(q)
    assert hit is not None
    assert [(rr.rrtype, rr.ttl) for rr in hit.answer] == [(RRType.CNAME, 60)]
    clock.now += 60
    assert cache.get(q) is None


def test_cname_answers_for_cname_queries_are_positive(clock: Clock) -> None:
    cache = Cache(clock=clock)
    q = question(rrtype=RRType.CNAME)
    assert cache.put(q, response("www.example.com. 60 IN CNAME web.example.com.", q=q))
    hit = cache.get(q)
    assert hit is not None
    assert hit.authority == []


def fill(cache: Cache, *names: str) -> None:
    for name in names:
        cache.put(
            question(name), response(f"{name} 60 IN A 192.0.2.1", q=question(name))
        )


def test_lru_eviction(clock: Clock) -> None:
    cache = Cache(max_entries=2, clock=clock)
    fill(cache, "a.example.", "b.example.")
    assert cache.get(question("a.example.")) is not None  # a is now most recent
    fill(cache, "c.example.")
    assert len(cache) == 2
    assert cache.evictions == 1
    assert cache.get(question("b.example.")) is None
    assert cache.get(question("a.example.")) is not None
    assert cache.get(question("c.example.")) is not None


def test_replacing_an_entry_does_not_evict(clock: Clock) -> None:
    cache = Cache(max_entries=2, clock=clock)
    fill(cache, "a.example.", "b.example.", "a.example.")
    assert len(cache) == 2
    assert cache.evictions == 0


def test_size_bound_holds_under_many_names(clock: Clock) -> None:
    cache = Cache(max_entries=50, clock=clock)
    fill(cache, *(f"n{i}.example." for i in range(500)))
    assert len(cache) == 50
    assert cache.evictions == 450


def test_bad_size() -> None:
    with pytest.raises(ValueError, match="max_entries"):
        Cache(max_entries=0)


def test_failures_are_cached_briefly(clock: Clock) -> None:
    cache = Cache(clock=clock)
    cache.put_failure(question(), 3)
    hit = cache.get(question())
    assert hit is not None
    assert (hit.rcode, hit.answer, hit.authority) == (Rcode.SERVFAIL, [], [])
    clock.now += 3
    assert cache.get(question()) is None
    cache.put_failure(question(), 0)
    assert len(cache) == 0
