# SPDX-License-Identifier: Apache-2.0
"""A skip list ordered by (score, member) with rank spans.

This is the ordered half of a sorted set (the other half is a dict from
member to score). Each node has a random height drawn with p = 1/4, so
search, insert and delete are O(log n) expected. Every forward pointer
also records its *span*, the number of level-0 steps it jumps over.
Summing spans along a search path gives a node's rank, which makes
ZRANK, rank-based ZRANGE and ZREMRANGEBYRANK O(log n) as well, instead of
a linear walk.

Ranks are 1-based internally (the header is rank 0); commands convert
to and from Redis's 0-based indexes. Nodes also keep a backward pointer
at level 0 for reverse iteration.
"""

from __future__ import annotations

import random
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Final

__all__ = [
    "LEX_NEG_INF",
    "LEX_POS_INF",
    "MAX_LEVEL",
    "LexRange",
    "ScoreRange",
    "SkipList",
    "SkipNode",
]

MAX_LEVEL: Final = 32
_P: Final = 0.25
# Level draws need speed, not unpredictability, and one generator serves
# every sorted set.
_SHARED_RNG: Final = random.Random()  # noqa: S311


class SkipNode:
    """One element; ``forward[i]`` / ``span[i]`` describe level ``i``."""

    __slots__ = ("backward", "forward", "member", "score", "span")

    def __init__(self, level: int, score: float, member: bytes) -> None:
        self.score = score
        self.member = member
        self.backward: SkipNode | None = None
        self.forward: list[SkipNode | None] = [None] * level
        self.span: list[int] = [0] * level


@dataclass(frozen=True, slots=True)
class ScoreRange:
    """``min <= score <= max``, either end optionally exclusive."""

    min: float
    max: float
    minex: bool = False
    maxex: bool = False

    def above_min(self, score: float) -> bool:
        return score > self.min if self.minex else score >= self.min

    def below_max(self, score: float) -> bool:
        return score < self.max if self.maxex else score <= self.max

    def contains(self, score: float) -> bool:
        return self.above_min(score) and self.below_max(score)

    def is_empty(self) -> bool:
        return self.min > self.max or (
            self.min == self.max and (self.minex or self.maxex)
        )


class _LexInfinity:
    def __init__(self, sign: int) -> None:
        self.sign = sign

    def __repr__(self) -> str:
        return "+" if self.sign > 0 else "-"


LEX_NEG_INF: Final = _LexInfinity(-1)
LEX_POS_INF: Final = _LexInfinity(1)


@dataclass(frozen=True, slots=True)
class LexRange:
    """A member range for ZRANGE BYLEX; ends are bytes or ``-`` / ``+``."""

    min: bytes | _LexInfinity
    max: bytes | _LexInfinity
    minex: bool = False
    maxex: bool = False

    def above_min(self, member: bytes) -> bool:
        if isinstance(self.min, _LexInfinity):
            return self.min.sign < 0
        return member > self.min if self.minex else member >= self.min

    def below_max(self, member: bytes) -> bool:
        if isinstance(self.max, _LexInfinity):
            return self.max.sign > 0
        return member < self.max if self.maxex else member <= self.max

    def contains(self, member: bytes) -> bool:
        return self.above_min(member) and self.below_max(member)

    def is_empty(self) -> bool:
        lo, hi = self.min, self.max
        if isinstance(lo, _LexInfinity) or isinstance(hi, _LexInfinity):
            lo_sign = lo.sign if isinstance(lo, _LexInfinity) else 0
            hi_sign = hi.sign if isinstance(hi, _LexInfinity) else 0
            return lo_sign > hi_sign or lo_sign == hi_sign != 0
        return lo > hi or (lo == hi and (self.minex or self.maxex))


def _before(node: SkipNode, score: float, member: bytes) -> bool:
    return node.score < score or (node.score == score and node.member < member)


class SkipList:
    """Nodes ordered by (score, member); members are unique by contract."""

    __slots__ = ("_rng", "header", "length", "level", "tail")

    def __init__(self, rng: random.Random | None = None) -> None:
        self._rng = rng if rng is not None else _SHARED_RNG
        self.header = SkipNode(MAX_LEVEL, 0.0, b"")
        self.tail: SkipNode | None = None
        self.length = 0
        self.level = 1

    def __len__(self) -> int:
        return self.length

    def _random_level(self) -> int:
        level = 1
        while level < MAX_LEVEL and self._rng.random() < _P:
            level += 1
        return level

    def _find_update(
        self, score: float, member: bytes
    ) -> tuple[list[SkipNode], list[int]]:
        """Per level, the last node before (score, member) and its rank."""
        update: list[SkipNode] = [self.header] * MAX_LEVEL
        rank = [0] * MAX_LEVEL
        x = self.header
        for i in range(self.level - 1, -1, -1):
            rank[i] = 0 if i == self.level - 1 else rank[i + 1]
            nxt = x.forward[i]
            while nxt is not None and _before(nxt, score, member):
                rank[i] += x.span[i]
                x = nxt
                nxt = x.forward[i]
            update[i] = x
        return update, rank

    def insert(self, score: float, member: bytes) -> SkipNode:
        """Insert a new member; the caller guarantees it is not present."""
        update, rank = self._find_update(score, member)
        level = self._random_level()
        if level > self.level:
            for i in range(self.level, level):
                rank[i] = 0
                update[i] = self.header
                self.header.span[i] = self.length
            self.level = level
        node = SkipNode(level, score, member)
        for i in range(level):
            prev = update[i]
            node.forward[i] = prev.forward[i]
            prev.forward[i] = node
            node.span[i] = prev.span[i] - (rank[0] - rank[i])
            prev.span[i] = rank[0] - rank[i] + 1
        for i in range(level, self.level):
            update[i].span[i] += 1
        node.backward = None if update[0] is self.header else update[0]
        after = node.forward[0]
        if after is not None:
            after.backward = node
        else:
            self.tail = node
        self.length += 1
        return node

    def _unlink(self, node: SkipNode, update: list[SkipNode]) -> None:
        for i in range(self.level):
            prev = update[i]
            if prev.forward[i] is node:
                prev.span[i] += node.span[i] - 1
                prev.forward[i] = node.forward[i]
            else:
                prev.span[i] -= 1
        after = node.forward[0]
        if after is not None:
            after.backward = node.backward
        else:
            self.tail = node.backward
        while self.level > 1 and self.header.forward[self.level - 1] is None:
            self.level -= 1
        self.length -= 1

    def delete(self, score: float, member: bytes) -> bool:
        update, _ = self._find_update(score, member)
        node = update[0].forward[0]
        if node is None or node.score != score or node.member != member:
            return False
        self._unlink(node, update)
        return True

    def update_score(self, score: float, member: bytes, new_score: float) -> SkipNode:
        """Move ``member`` from ``score`` to ``new_score``; it must exist."""
        update, _ = self._find_update(score, member)
        node = update[0].forward[0]
        if node is None or node.score != score or node.member != member:
            raise KeyError(member)
        prev, after = node.backward, node.forward[0]
        if (prev is None or prev.score < new_score) and (
            after is None or after.score > new_score
        ):
            # Still between its neighbours: no relinking needed.
            node.score = new_score
            return node
        self._unlink(node, update)
        return self.insert(new_score, member)

    def rank(self, score: float, member: bytes) -> int:
        """1-based rank of the member, or 0 if it is not in the list."""
        rank = 0
        x = self.header
        for i in range(self.level - 1, -1, -1):
            nxt = x.forward[i]
            while nxt is not None and (
                _before(nxt, score, member)
                or (nxt.score == score and nxt.member == member)
            ):
                rank += x.span[i]
                x = nxt
                nxt = x.forward[i]
            if x is not self.header and x.member == member:
                return rank
        return 0

    def by_rank(self, rank: int) -> SkipNode | None:
        """The node at 1-based ``rank``, or None when out of range."""
        if rank < 1 or rank > self.length:
            return None
        traversed = 0
        x = self.header
        for i in range(self.level - 1, -1, -1):
            nxt = x.forward[i]
            while nxt is not None and traversed + x.span[i] <= rank:
                traversed += x.span[i]
                x = nxt
                nxt = x.forward[i]
            if traversed == rank:
                return x
        return None

    def _last_where(self, before: Callable[[SkipNode], bool]) -> SkipNode:
        """The last node for which ``before`` holds (or the header)."""
        x = self.header
        for i in range(self.level - 1, -1, -1):
            nxt = x.forward[i]
            while nxt is not None and before(nxt):
                x = nxt
                nxt = x.forward[i]
        return x

    def first_in_score_range(self, r: ScoreRange) -> SkipNode | None:
        if r.is_empty():
            return None
        node = self._last_where(lambda n: not r.above_min(n.score)).forward[0]
        return node if node is not None and r.below_max(node.score) else None

    def last_in_score_range(self, r: ScoreRange) -> SkipNode | None:
        if r.is_empty():
            return None
        node = self._last_where(lambda n: r.below_max(n.score))
        if node is self.header or not r.above_min(node.score):
            return None
        return node

    def first_in_lex_range(self, r: LexRange) -> SkipNode | None:
        if r.is_empty():
            return None
        node = self._last_where(lambda n: not r.above_min(n.member)).forward[0]
        return node if node is not None and r.below_max(node.member) else None

    def last_in_lex_range(self, r: LexRange) -> SkipNode | None:
        if r.is_empty():
            return None
        node = self._last_where(lambda n: r.below_max(n.member))
        if node is self.header or not r.above_min(node.member):
            return None
        return node

    def _delete_while(
        self,
        update: list[SkipNode],
        keep_going: Callable[[SkipNode], bool],
        on_delete: Callable[[SkipNode], None],
    ) -> int:
        removed = 0
        node = update[0].forward[0]
        while node is not None and keep_going(node):
            after = node.forward[0]
            self._unlink(node, update)
            on_delete(node)
            removed += 1
            node = after
        return removed

    def _update_before(self, before: Callable[[SkipNode], bool]) -> list[SkipNode]:
        update: list[SkipNode] = [self.header] * MAX_LEVEL
        x = self.header
        for i in range(self.level - 1, -1, -1):
            nxt = x.forward[i]
            while nxt is not None and before(nxt):
                x = nxt
                nxt = x.forward[i]
            update[i] = x
        return update

    def delete_range_by_score(
        self, r: ScoreRange, on_delete: Callable[[SkipNode], None]
    ) -> int:
        update = self._update_before(lambda n: not r.above_min(n.score))
        return self._delete_while(update, lambda n: r.below_max(n.score), on_delete)

    def delete_range_by_lex(
        self, r: LexRange, on_delete: Callable[[SkipNode], None]
    ) -> int:
        update = self._update_before(lambda n: not r.above_min(n.member))
        return self._delete_while(update, lambda n: r.below_max(n.member), on_delete)

    def delete_range_by_rank(
        self, start: int, end: int, on_delete: Callable[[SkipNode], None]
    ) -> int:
        """Delete 1-based ranks ``start..end`` inclusive."""
        update: list[SkipNode] = [self.header] * MAX_LEVEL
        traversed = 0
        x = self.header
        for i in range(self.level - 1, -1, -1):
            nxt = x.forward[i]
            while nxt is not None and traversed + x.span[i] < start:
                traversed += x.span[i]
                x = nxt
                nxt = x.forward[i]
            update[i] = x
        removed = 0
        node = x.forward[0]
        while node is not None and traversed + 1 <= end:
            after = node.forward[0]
            self._unlink(node, update)
            on_delete(node)
            removed += 1
            traversed += 1
            node = after
        return removed

    def __iter__(self) -> Iterator[SkipNode]:
        node = self.header.forward[0]
        while node is not None:
            yield node
            node = node.forward[0]

    def iter_from(
        self, node: SkipNode | None, *, reverse: bool = False
    ) -> Iterator[SkipNode]:
        """Walk from ``node`` (inclusive) forwards, or backwards if ``reverse``."""
        while node is not None:
            yield node
            node = node.backward if reverse else node.forward[0]
