# SPDX-License-Identifier: Apache-2.0
"""Per-second time series of a benchmark run.

Each slot covers one second of the measurement window and keeps its own
request, byte and error counts plus a latency histogram, so per-second
percentiles stay exact after merging the series of several worker
processes. Slots are indexed by whole seconds since the start of the
measurement; workers share that start instant, so slot ``i`` of every
worker covers the same wall-clock second and merging is a slot-wise sum.

The series is bounded by the run duration: a slot index beyond
``max_slots`` is clamped into the last slot instead of growing the list,
which keeps a stray late timestamp from allocating memory.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from typing import Any

from shardnet.common.histogram import Histogram

__all__ = ["DEFAULT_MAX_SLOTS", "Slot", "SlotSummary", "TimeSeries"]

DEFAULT_MAX_SLOTS = 86_400
_NS_PER_S = 1_000_000_000


@dataclass
class Slot:
    """Counters for one second of the run."""

    requests: int = 0
    errors: int = 0
    bytes: int = 0
    hist: Histogram = field(default_factory=Histogram)
    lost: int = 0

    def merge(self, other: Slot) -> None:
        self.requests += other.requests
        self.errors += other.errors
        self.lost += other.lost
        self.bytes += other.bytes
        self.hist.merge(other.hist)

    def to_dict(self) -> dict[str, Any]:
        return {
            "requests": self.requests,
            "errors": self.errors,
            "bytes": self.bytes,
            "hist": self.hist.to_dict(),
            "lost": self.lost,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Slot:
        return cls(
            requests=int(data.get("requests", 0)),
            errors=int(data.get("errors", 0)),
            bytes=int(data.get("bytes", 0)),
            hist=Histogram.from_dict(data.get("hist", {})),
            lost=int(data.get("lost", 0)),
        )


@dataclass(frozen=True)
class SlotSummary:
    """What reports show for one second: rates and microsecond latencies."""

    second: int
    rps: float
    p50_us: float
    p99_us: float
    errors: int
    mbps: float
    lost: int = 0


class TimeSeries:
    """Slots for seconds ``0 .. n-1`` of the measurement window."""

    __slots__ = ("_slots", "max_slots")

    def __init__(self, max_slots: int = DEFAULT_MAX_SLOTS) -> None:
        if max_slots < 1:
            raise ValueError("max_slots must be >= 1")
        self.max_slots = max_slots
        self._slots: list[Slot] = []

    def slot_at(self, offset_ns: int) -> Slot:
        """Slot covering ``offset_ns`` after the start of measurement."""
        idx = min(max(offset_ns, 0) // _NS_PER_S, self.max_slots - 1)
        slots = self._slots
        while len(slots) <= idx:
            slots.append(Slot())
        return slots[idx]

    def record(self, offset_ns: int, latency_ns: int, nbytes: int = 0) -> None:
        slot = self.slot_at(offset_ns)
        slot.requests += 1
        slot.bytes += nbytes
        slot.hist.record(latency_ns)

    def record_error(self, offset_ns: int) -> None:
        self.slot_at(offset_ns).errors += 1

    def record_lost(self, offset_ns: int, count: int = 1) -> None:
        self.slot_at(offset_ns).lost += count

    def record_bytes(self, offset_ns: int, nbytes: int) -> None:
        self.slot_at(offset_ns).bytes += nbytes

    def merge(self, other: TimeSeries) -> None:
        for i, slot in enumerate(other._slots):
            self.slot_at(i * _NS_PER_S).merge(slot)

    def truncate(self, seconds: int) -> None:
        """Drop slots at or beyond ``seconds`` (a partial trailing second)."""
        del self._slots[max(seconds, 0) :]

    def __len__(self) -> int:
        return len(self._slots)

    def __iter__(self) -> Iterator[Slot]:
        return iter(self._slots)

    def __getitem__(self, idx: int) -> Slot:
        return self._slots[idx]

    def summary(self, second: int) -> SlotSummary:
        """Rates and percentiles of one second (zeros if nothing happened)."""
        s = self._slots[second] if 0 <= second < len(self._slots) else Slot()
        return SlotSummary(
            second=second,
            rps=float(s.requests),
            p50_us=s.hist.percentile(50) / 1e3,
            p99_us=s.hist.percentile(99) / 1e3,
            errors=s.errors,
            mbps=s.bytes / 1e6,
            lost=s.lost,
        )

    def summaries(self) -> list[SlotSummary]:
        """One :class:`SlotSummary` per second, for reports and charts."""
        return [self.summary(i) for i in range(len(self._slots))]

    def to_dict(self) -> list[dict[str, Any]]:
        return [s.to_dict() for s in self._slots]

    @classmethod
    def from_dict(
        cls, data: list[Mapping[str, Any]], max_slots: int = DEFAULT_MAX_SLOTS
    ) -> TimeSeries:
        if not isinstance(data, list):
            raise ValueError("time series must be a list")
        ts = cls(max_slots)
        ts._slots = [Slot.from_dict(d) for d in data[:max_slots]]
        return ts
