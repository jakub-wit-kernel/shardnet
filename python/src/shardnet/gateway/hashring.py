# SPDX-License-Identifier: Apache-2.0
"""A consistent-hash ring with virtual nodes.

Each node is placed on a 64-bit ring at ``virtual_nodes * weight``
pseudo-random points; a key belongs to the first point clockwise from
its own hash. Adding or removing a node therefore only moves the keys
on the arcs that node gains or loses, about ``1/n`` of them, and many
virtual nodes per node keep the arcs (and so the load) even.

Lookups can skip nodes: when the owner of a key is unavailable the walk
continues clockwise to the next acceptable node, so the key's traffic
spreads over the survivors and returns to its owner once it is back.
"""

from __future__ import annotations

import bisect
import hashlib
from collections.abc import Callable, Iterable

__all__ = ["HashRing", "ring_hash"]


def ring_hash(data: str) -> int:
    """A stable 64-bit hash (``hash()`` is salted per process)."""
    digest = hashlib.blake2b(data.encode("utf-8", "surrogatepass"), digest_size=8)
    return int.from_bytes(digest.digest(), "big")


class HashRing:
    """Nodes (by name) placed on a hash ring."""

    def __init__(
        self, nodes: Iterable[tuple[str, int]], virtual_nodes: int = 160
    ) -> None:
        if virtual_nodes < 1:
            raise ValueError("virtual_nodes must be at least 1")
        points: list[tuple[int, str]] = []
        names: set[str] = set()
        for name, weight in nodes:
            names.add(name)
            points.extend(
                (ring_hash(f"{name}#{i}"), name) for i in range(virtual_nodes * weight)
            )
        points.sort()
        self._hashes = [h for h, _ in points]
        self._owners = [name for _, name in points]
        self._nodes = frozenset(names)

    @property
    def nodes(self) -> frozenset[str]:
        return self._nodes

    def __len__(self) -> int:
        """Number of points on the ring."""
        return len(self._hashes)

    def lookup(
        self, key: str, accept: Callable[[str], bool] | None = None
    ) -> str | None:
        """The node owning ``key``, skipping nodes ``accept`` rejects."""
        if not self._hashes:
            return None
        start = bisect.bisect_left(self._hashes, ring_hash(key))
        rejected: set[str] = set()
        count = len(self._hashes)
        for i in range(count):
            owner = self._owners[(start + i) % count]
            if owner in rejected:
                continue
            if accept is None or accept(owner):
                return owner
            rejected.add(owner)
            if len(rejected) == len(self._nodes):
                break
        return None
