# SPDX-License-Identifier: Apache-2.0
"""The sorted set value: a member-to-score dict plus a skip list.

The dict answers ZSCORE and membership in O(1); the skip list keeps the
(score, member) order for ranges and ranks. Every mutation goes through
this class so the two halves can never disagree.
"""

from __future__ import annotations

import random
from collections.abc import Iterator

from .skiplist import SkipList, SkipNode

__all__ = ["ZSet"]


class ZSet:
    """A sorted set of unique ``bytes`` members with float scores."""

    __slots__ = ("scores", "sl")

    def __init__(self, rng: random.Random | None = None) -> None:
        self.scores: dict[bytes, float] = {}
        self.sl = SkipList(rng)

    def __len__(self) -> int:
        return len(self.scores)

    def __contains__(self, member: bytes) -> bool:
        return member in self.scores

    def __iter__(self) -> Iterator[SkipNode]:
        return iter(self.sl)

    def score(self, member: bytes) -> float | None:
        return self.scores.get(member)

    def set(self, member: bytes, score: float) -> bool:
        """Insert or move ``member``; True if it was newly added."""
        current = self.scores.get(member)
        if current is None:
            self.sl.insert(score, member)
            self.scores[member] = score
            return True
        if current != score:
            self.sl.update_score(current, member, score)
            self.scores[member] = score
        return False

    def remove(self, member: bytes) -> bool:
        score = self.scores.pop(member, None)
        if score is None:
            return False
        self.sl.delete(score, member)
        return True

    def rank(self, member: bytes) -> int | None:
        """0-based rank in ascending order, or None if absent."""
        score = self.scores.get(member)
        if score is None:
            return None
        return self.sl.rank(score, member) - 1

    def forget(self, node: SkipNode) -> None:
        """Drop ``node``'s member from the dict after a skip list range delete."""
        del self.scores[node.member]

    def items(self) -> list[tuple[bytes, float]]:
        """(member, score) pairs in ascending order."""
        return [(n.member, n.score) for n in self.sl]

    def copy(self) -> ZSet:
        clone = ZSet()
        for node in self.sl:
            clone.set(node.member, node.score)
        return clone
