# SPDX-License-Identifier: Apache-2.0
"""Response cache for the forwarder, keyed by question.

An entry keeps the rcode, answer and authority records of one upstream
response. It lives for the smallest TTL among its answer records,
clamped to ``[min_ttl, max_ttl]``. When served, every TTL is reduced by
the time the entry has spent in the cache, so downstream caches never
hold data longer than the origin allowed.

The additional section is not cached: it is only a hint, and keeping
it would let one response plant addresses for names nobody asked about.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass

from .constants import Flag, Rcode
from .message import Message, Question, ResourceRecord
from .name import Name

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


class Cache:
    """Question-keyed response cache with TTL decay (module docstring)."""

    def __init__(
        self,
        *,
        min_ttl: int = 0,
        max_ttl: int = 86400,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not 0 <= min_ttl <= max_ttl:
            raise ValueError("need 0 <= min_ttl <= max_ttl")
        self.min_ttl = min_ttl
        self.max_ttl = max_ttl
        self._clock = clock
        self._entries: OrderedDict[_Key, _Entry] = OrderedDict()
        self.hits = 0
        self.misses = 0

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
        if Flag.TC in response.flags or response.rcode != Rcode.NOERROR:
            return False
        if not response.answer:
            return False
        ttl = self._clamp(min(rr.ttl for rr in response.answer))
        if ttl <= 0:
            return False
        answer = [rr.with_ttl(min(self._clamp(rr.ttl), ttl)) for rr in response.answer]
        self._store(question, response.rcode, answer, [], ttl)
        return True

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
