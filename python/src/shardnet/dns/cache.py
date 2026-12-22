# SPDX-License-Identifier: Apache-2.0
"""Response cache for the forwarder, keyed by question.

An entry keeps the rcode, answer and authority records of one upstream
response. It lives for the smallest TTL among its answer records,
clamped to ``[min_ttl, max_ttl]``. When served, every TTL is reduced by
the time the entry has spent in the cache, so downstream caches never
hold data longer than the origin allowed.

Negative answers (NXDOMAIN and NODATA) are cached per RFC 2308 for
``min(SOA TTL, SOA MINIMUM)``, capped at ``max_negative_ttl``, and only
when the response carries the SOA that justifies that time; the SOA is
kept so it can be served again with its decayed TTL.

Resolution failures are remembered too, briefly and only when the
forwarder asks (:meth:`Cache.put_failure`), as RFC 9520 requires.

The cache holds at most ``max_entries`` entries and evicts the least
recently used one, so memory stays bounded whatever clients ask for.

The additional section is not cached: it is only a hint, and keeping
it would let one response plant addresses for names nobody asked about.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass

from .constants import Flag, Rcode, RRType
from .message import Message, Question, ResourceRecord
from .name import Name
from .rdata import SOA

__all__ = ["Cache", "CachedAnswer"]

_Key = tuple[Name, int, int]


@dataclass(frozen=True, slots=True)
class CachedAnswer:
    """What the cache hands back: records with TTLs already decayed."""

    rcode: int
    answer: list[ResourceRecord]
    authority: list[ResourceRecord]


@dataclass(slots=True)
class _Entry:
    rcode: int
    answer: list[ResourceRecord]
    authority: list[ResourceRecord]
    stored_at: float
    expires_at: float


def _is_negative(question: Question, response: Message) -> bool:
    """NXDOMAIN, or NODATA: no record of the asked type in the answer."""
    if response.rcode == Rcode.NXDOMAIN:
        return True
    if question.rrtype in (RRType.ANY, RRType.CNAME):
        return not response.answer
    return not any(rr.rrtype == question.rrtype for rr in response.answer)


class Cache:
    """Question-keyed response cache with TTL decay (module docstring)."""

    def __init__(
        self,
        *,
        max_entries: int = 10000,
        min_ttl: int = 0,
        max_ttl: int = 86400,
        max_negative_ttl: int = 3600,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not 0 <= min_ttl <= max_ttl:
            raise ValueError("need 0 <= min_ttl <= max_ttl")
        if max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        self.max_entries = max_entries
        self.min_ttl = min_ttl
        self.max_ttl = max_ttl
        self.max_negative_ttl = max_negative_ttl
        self._clock = clock
        self._entries: OrderedDict[_Key, _Entry] = OrderedDict()
        self.hits = 0
        self.misses = 0
        self.evictions = 0

    def __len__(self) -> int:
        return len(self._entries)

    def clear(self) -> None:
        self._entries.clear()

    @staticmethod
    def _key(question: Question) -> _Key:
        return (question.name, question.rrtype, question.rrclass)

    def get(self, question: Question) -> CachedAnswer | None:
        key = self._key(question)
        entry = self._entries.get(key)
        now = self._clock()
        if entry is None or now >= entry.expires_at:
            if entry is not None:
                del self._entries[key]
            self.misses += 1
            return None
        self.hits += 1
        self._entries.move_to_end(key)
        elapsed = int(now - entry.stored_at)
        return CachedAnswer(
            entry.rcode,
            [rr.with_ttl(max(0, rr.ttl - elapsed)) for rr in entry.answer],
            [rr.with_ttl(max(0, rr.ttl - elapsed)) for rr in entry.authority],
        )

    def _clamp(self, ttl: int) -> int:
        return max(self.min_ttl, min(self.max_ttl, ttl))

    def put(self, question: Question, response: Message) -> bool:
        """Cache ``response`` if it is cacheable; report whether it was."""
        if Flag.TC in response.flags:
            return False
        if response.rcode not in (Rcode.NOERROR, Rcode.NXDOMAIN):
            return False
        ttls = [self._clamp(rr.ttl) for rr in response.answer]
        authority: list[ResourceRecord] = []
        if _is_negative(question, response):
            soa = next(
                (rr for rr in response.authority if rr.rrtype == RRType.SOA), None
            )
            if soa is None:
                return False  # RFC 2308 section 5: no SOA, no negative caching
            minimum = soa.rdata.minimum if isinstance(soa.rdata, SOA) else soa.ttl
            negative_ttl = min(soa.ttl, minimum, self.max_negative_ttl)
            authority = [soa.with_ttl(negative_ttl)]
            ttls.append(negative_ttl)
        ttl = min(ttls)
        if ttl <= 0:
            return False
        answer = [rr.with_ttl(min(self._clamp(rr.ttl), ttl)) for rr in response.answer]
        self._store(question, response.rcode, answer, authority, ttl)
        return True

    def put_failure(self, question: Question, ttl: int) -> None:
        """Remember that resolving ``question`` failed (RFC 9520).

        Serving SERVFAIL from the cache for a few seconds keeps a broken
        or unreachable upstream from being hammered by every client
        retry, which is what made resolution failures amplify outages.
        """
        if ttl > 0:
            self._store(question, Rcode.SERVFAIL, [], [], ttl)

    def _store(
        self,
        question: Question,
        rcode: int,
        answer: list[ResourceRecord],
        authority: list[ResourceRecord],
        ttl: int,
    ) -> None:
        now = self._clock()
        key = self._key(question)
        self._entries[key] = _Entry(rcode, answer, authority, now, now + ttl)
        self._entries.move_to_end(key)
        while len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)
            self.evictions += 1
