# SPDX-License-Identifier: Apache-2.0
"""Choosing a partition for a record.

Keyed records go to ``murmur2(key) mod partitions``, so every record with
the same key lands in the same partition (and therefore stays ordered)
for as long as the partition count does not change. The hash is the
32-bit MurmurHash2 with the seed Kafka's default partitioner uses, so
the mapping is stable across processes, platforms and Python versions,
unlike ``hash()``.

Records without a key are spread round-robin, per topic.
"""

from __future__ import annotations

import itertools

__all__ = ["Partitioner", "murmur2"]

_M = 0x5BD1E995
_SEED = 0x9747B28C
_MASK = 0xFFFFFFFF


def murmur2(data: bytes) -> int:
    """32-bit MurmurHash2 of ``data`` as an unsigned integer."""
    length = len(data)
    h = (_SEED ^ length) & _MASK
    tail = length & ~3
    for i in range(0, tail, 4):
        k = int.from_bytes(data[i : i + 4], "little")
        k = (k * _M) & _MASK
        k ^= k >> 24
        k = (k * _M) & _MASK
        h = ((h * _M) & _MASK) ^ k
    rest = length & 3
    if rest == 3:
        h ^= data[tail + 2] << 16
    if rest >= 2:
        h ^= data[tail + 1] << 8
    if rest >= 1:
        h ^= data[tail]
        h = (h * _M) & _MASK
    h ^= h >> 13
    h = (h * _M) & _MASK
    h ^= h >> 15
    return h


class Partitioner:
    """Key hash for keyed records, per-topic round-robin otherwise."""

    def __init__(self) -> None:
        self._counters: dict[str, itertools.count[int]] = {}

    def partition(self, topic: str, key: bytes | None, partitions: int) -> int:
        if partitions <= 0:
            raise ValueError("a topic has at least one partition")
        if key is not None:
            # Clear the sign bit rather than abs(), as Kafka does, so the
            # same key maps to the same partition in both systems.
            return (murmur2(key) & 0x7FFFFFFF) % partitions
        counter = self._counters.setdefault(topic, itertools.count())
        return next(counter) % partitions
