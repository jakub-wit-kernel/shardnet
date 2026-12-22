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
