# SPDX-License-Identifier: Apache-2.0
"""Log-linear histogram for latency recording.

This is the Python twin of ``sn_hist`` in the C engine and uses the same
bucket layout, so numbers from either side can be compared directly.
Values below 32 are exact. Above that, each power-of-two range is split
into 32 equal sub-buckets, which bounds the relative error to about 3%.
Recording is O(1), and histograms from different workers can be merged.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Iterator, Mapping
from typing import Any

__all__ = [
    "BUCKETS",
    "SUB_BITS",
    "Histogram",
    "bucket_high",
    "bucket_index",
    "bucket_low",
]

SUB_BITS = 5
SUB = 1 << SUB_BITS
BUCKETS = (64 - SUB_BITS + 1) * SUB
_MAX_VALUE = (1 << 64) - 1


def bucket_index(value: int) -> int:
    """Bucket holding ``value`` (0 <= value < 2**64)."""
    if value < 0 or value > _MAX_VALUE:
        raise ValueError(f"value out of range: {value}")
    if value < SUB:
        return value
    e = value.bit_length() - 1
    return (e - SUB_BITS + 1) * SUB + ((value >> (e - SUB_BITS)) & (SUB - 1))


def bucket_low(idx: int) -> int:
    """Smallest value that lands in bucket ``idx``."""
    if not 0 <= idx < BUCKETS:
        raise IndexError(idx)
    if idx < SUB:
        return idx
    e = idx // SUB + SUB_BITS - 1
    return (SUB + idx % SUB) << (e - SUB_BITS)


def bucket_high(idx: int) -> int:
    """Largest value that lands in bucket ``idx``."""
    if idx < SUB:
        return bucket_low(idx)
    e = idx // SUB + SUB_BITS - 1
    return bucket_low(idx) + (1 << (e - SUB_BITS)) - 1


class Histogram:
    """Mergeable histogram of non-negative integers (typically nanoseconds).

    Counts are kept sparsely in a dict: a latency histogram usually touches
    a few dozen of the 1,920 buckets, so this is far smaller than a list.
    """

    __slots__ = ("_counts", "max", "min", "sum", "total")

    def __init__(self, values: Iterable[int] = ()) -> None:
        self._counts: dict[int, int] = {}
        self.total = 0
        self.sum = 0
        self.min: int | None = None
        self.max: int | None = None
        for v in values:
            self.record(v)

    def record(self, value: int, count: int = 1) -> None:
        """Add ``count`` samples of ``value``."""
        if count <= 0:
            if count == 0:
                return
            raise ValueError("count must be >= 0")
        idx = bucket_index(value)
        self._counts[idx] = self._counts.get(idx, 0) + count
        self.total += count
        self.sum += value * count
        if self.min is None or value < self.min:
            self.min = value
        if self.max is None or value > self.max:
            self.max = value

    def merge(self, other: Histogram) -> None:
        """Fold ``other`` into this histogram."""
        for idx, n in other._counts.items():
            self._counts[idx] = self._counts.get(idx, 0) + n
        self.total += other.total
        self.sum += other.sum
        if other.min is not None and (self.min is None or other.min < self.min):
            self.min = other.min
        if other.max is not None and (self.max is None or other.max > self.max):
            self.max = other.max

    def copy(self) -> Histogram:
        """An independent histogram with the same samples."""
        h = Histogram()
        h._counts = dict(self._counts)
        h.total = self.total
        h.sum = self.sum
        h.min = self.min
        h.max = self.max
        return h

    def reset(self) -> None:
        self._counts.clear()
        self.total = 0
        self.sum = 0
        self.min = None
        self.max = None

    def __len__(self) -> int:
        return self.total

    def __bool__(self) -> bool:
        return self.total > 0

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Histogram):
            return NotImplemented
        return (
            self._counts == other._counts
            and self.total == other.total
            and self.sum == other.sum
            and self.min == other.min
            and self.max == other.max
        )

    __hash__ = None  # type: ignore[assignment]  # mutable

    def mean(self) -> float:
        return self.sum / self.total if self.total else 0.0

    def percentile(self, p: float) -> int:
        """Value at percentile ``p`` (0 < p <= 100), by nearest rank.

        Returns the midpoint of the bucket holding the sample of rank
        ceil(p / 100 * total), clamped to the observed min and max, and
        0 for an empty histogram.
        """
        if not 0 < p <= 100:
            raise ValueError("percentile must be in (0, 100]")
        if self.total == 0 or self.min is None or self.max is None:
            return 0
        if p >= 100:
            return self.max
        want = p / 100.0 * self.total
        rank = int(want)
        # Same tolerance as the C code: 0.7 * 10 must stay rank 7.
        if rank < want * (1.0 - 1e-12):
            rank += 1
        rank = max(rank, 1)
        seen = 0
        for idx in sorted(self._counts):
            seen += self._counts[idx]
            if seen >= rank:
                lo = bucket_low(idx)
                v = lo + (bucket_high(idx) - lo) // 2
                return min(max(v, self.min), self.max)
        return self.max  # pragma: no cover - counts always sum to total

    def percentiles(self, ps: Iterable[float]) -> dict[float, int]:
        return {p: self.percentile(p) for p in ps}

    def buckets(self) -> Iterator[tuple[int, int, int]]:
        """Yield ``(low, high, count)`` for every non-empty bucket in order."""
        for idx in sorted(self._counts):
            yield bucket_low(idx), bucket_high(idx), self._counts[idx]

    def stddev(self) -> float:
        """Standard deviation estimated from bucket midpoints."""
        if self.total < 2:
            return 0.0
        mean = self.mean()
        acc = 0.0
        for lo, hi, n in self.buckets():
            mid = lo + (hi - lo) / 2
            acc += n * (mid - mean) ** 2
        return math.sqrt(acc / (self.total - 1))

    def to_dict(self) -> dict[str, Any]:
        """JSON-friendly form; :meth:`from_dict` restores it exactly."""
        return {
            "total": self.total,
            "sum": self.sum,
            "min": self.min,
            "max": self.max,
            "counts": {str(k): v for k, v in sorted(self._counts.items())},
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Histogram:
        h = cls()
        counts = data.get("counts", {})
        if not isinstance(counts, Mapping):
            raise ValueError("counts must be a mapping")
        for k, v in counts.items():
            idx = int(k)
            if not 0 <= idx < BUCKETS or int(v) < 0:
                raise ValueError(f"bad bucket {k}={v}")
            if int(v):
                h._counts[idx] = int(v)
        h.total = int(data.get("total", 0))
        h.sum = int(data.get("sum", 0))
        h.min = None if data.get("min") is None else int(data["min"])
        h.max = None if data.get("max") is None else int(data["max"])
        if sum(h._counts.values()) != h.total:
            raise ValueError("bucket counts do not add up to total")
        return h

    def __repr__(self) -> str:
        if not self.total:
            return "Histogram(empty)"
        return (
            f"Histogram(n={self.total}, min={self.min}, "
            f"p50={self.percentile(50)}, p99={self.percentile(99)}, "
            f"max={self.max})"
        )
