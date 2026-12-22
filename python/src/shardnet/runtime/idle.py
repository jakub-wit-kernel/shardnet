# SPDX-License-Identifier: Apache-2.0
"""O(1) idle tracking: an activity-ordered list, like the C engine's LRU.

Every connection of a worker shares one idle timeout, so ordering
connections by last activity is enough: the oldest one always expires
first. An ``OrderedDict`` gives the same O(1) operations as the C
intrusive list: :meth:`IdleList.touch` moves an entry to the tail, and
:meth:`IdleList.pop_expired` pops from the head until it meets an entry
that has not expired yet. One timer per worker, armed for
:meth:`IdleList.next_expiry`, replaces a timer per connection.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Hashable, Iterator
from typing import Generic, TypeVar

__all__ = ["IdleList"]

K = TypeVar("K", bound=Hashable)


class IdleList(Generic[K]):
    """Keys ordered by last activity, oldest first.

    The worker also uses it as its registry of live connections, which
    is why it supports ``len``, ``in`` and iteration.
    """

    __slots__ = ("_items",)

    def __init__(self) -> None:
        self._items: OrderedDict[K, float] = OrderedDict()

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def __iter__(self) -> Iterator[K]:
        """Keys from least to most recently active."""
        return iter(self._items)

    def touch(self, key: K, now: float) -> None:
        """Record activity on ``key`` (adding it if new): O(1)."""
        items = self._items
        items[key] = now
        items.move_to_end(key)

    def remove(self, key: K) -> bool:
        """Forget ``key``; returns False if it was not tracked."""
        return self._items.pop(key, None) is not None

    def last_active(self, key: K) -> float:
        return self._items[key]

    def oldest(self) -> tuple[K, float] | None:
        """The least recently active entry and its timestamp."""
        if not self._items:
            return None
        key = next(iter(self._items))
        return key, self._items[key]

    def next_expiry(self, timeout: float) -> float | None:
        """When the oldest entry expires, or None if the list is empty."""
        head = self.oldest()
        return None if head is None else head[1] + timeout

    def pop_expired(self, now: float, timeout: float) -> list[K]:
        """Remove and return every key idle for at least ``timeout``.

        The cost is proportional to the number of expired keys, plus one
        look at the first live one.
        """
        expired: list[K] = []
        items = self._items
        while items:
            key, stamp = next(iter(items.items()))
            if now - stamp < timeout:
                break
            del items[key]
            expired.append(key)
        return expired
