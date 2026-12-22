# SPDX-License-Identifier: Apache-2.0
"""Per-worker counters, field for field the same as the C ``sn_stats``.

Each worker owns one :class:`Stats` and is its only writer, so updates are
plain attribute increments. Aggregation sums workers' snapshots; in
multi-process mode the snapshots travel as JSON (:meth:`Stats.to_dict`).

A :class:`WorkerReport` pairs a worker's counters with a histogram of
its connections' lifetimes, which merges exactly across processes.

``active`` and ``pending_out`` are gauges: they describe the present, not
a history. When a worker process dies, its gauges die with it, but its
counters still belong in the totals (:meth:`Stats.counters_only`).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Mapping
from typing import Any, ClassVar

from shardnet.common.histogram import Histogram

__all__ = ["Stats", "WorkerReport", "aggregate"]


@dataclasses.dataclass(slots=True)
class Stats:
    """Connection and datagram counters for one worker or a sum of workers."""

    accepted: int = 0
    """Connections accepted."""
    rejected: int = 0
    """Connections closed at accept because the worker was full or draining."""
    closed: int = 0
    """Connections closed, for any reason."""
    active: int = 0
    """Connections open right now."""
    timeouts: int = 0
    """Connections closed by the idle timeout."""
    bytes_in: int = 0
    bytes_out: int = 0
    read_pauses: int = 0
    """Times backpressure stopped reading from a connection."""
    pending_out: int = 0
    """Bytes queued for sending right now."""
    udp_in: int = 0
    udp_out: int = 0
    udp_dropped: int = 0
    """Datagrams over the size limit, and sends that failed or were shed."""

    GAUGES: ClassVar[frozenset[str]] = frozenset({"active", "pending_out"})

    @classmethod
    def field_names(cls) -> tuple[str, ...]:
        return tuple(f.name for f in dataclasses.fields(cls))

    def copy(self) -> Stats:
        return dataclasses.replace(self)

    def add(self, other: Stats) -> None:
        """Add ``other``'s values to this one, field by field."""
        for name in self.field_names():
            setattr(self, name, getattr(self, name) + getattr(other, name))

    def __add__(self, other: Stats) -> Stats:
        if not isinstance(other, Stats):
            return NotImplemented
        out = self.copy()
        out.add(other)
        return out

    def counters_only(self) -> Stats:
        """A copy with the gauges zeroed, for folding in a dead worker."""
        out = self.copy()
        for name in self.GAUGES:
            setattr(out, name, 0)
        return out

    def to_dict(self) -> dict[str, int]:
        return {name: getattr(self, name) for name in self.field_names()}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Stats:
        """Parse :meth:`to_dict` output, ignoring unknown keys.

        Unknown keys are skipped so a newer worker can report a field an
        older supervisor does not know. Known keys must be non-negative
        integers: the data comes from another process.
        """
        values: dict[str, int] = {}
        for name in cls.field_names():
            if name not in data:
                continue
            value = data[name]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"stats field {name!r} must be a non-negative int")
            values[name] = value
        return cls(**values)

    def format(self) -> str:
        """One log line in the same order and names as ``snserver``."""
        return (
            f"active={self.active} accepted={self.accepted} "
            f"rejected={self.rejected} timeouts={self.timeouts} "
            f"in={self.bytes_in} out={self.bytes_out} "
            f"pending_out={self.pending_out} pauses={self.read_pauses} "
            f"udp_in={self.udp_in} udp_out={self.udp_out} "
            f"udp_dropped={self.udp_dropped}"
        )


def aggregate(stats: Iterable[Stats]) -> Stats:
    """Sum of every worker's stats."""
    total = Stats()
    for s in stats:
        total.add(s)
    return total


@dataclasses.dataclass(slots=True)
class WorkerReport:
    """A worker's counters and the lifetimes of its closed connections."""

    stats: Stats = dataclasses.field(default_factory=Stats)
    lifetimes: Histogram = dataclasses.field(default_factory=Histogram)
    """Microseconds from accept to close, one sample per closed connection."""

    def to_dict(self) -> dict[str, Any]:
        return {"stats": self.stats.to_dict(), "lifetimes": self.lifetimes.to_dict()}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> WorkerReport:
        """Parse :meth:`to_dict` output; a missing histogram is empty."""
        stats = data.get("stats")
        lifetimes = data.get("lifetimes")
        if not isinstance(stats, Mapping):
            raise ValueError("report needs a stats object")
        if lifetimes is not None and not isinstance(lifetimes, Mapping):
            raise ValueError("lifetimes must be an object")
        try:
            hist = Histogram.from_dict(lifetimes) if lifetimes else Histogram()
        except (TypeError, ValueError) as e:
            raise ValueError(f"bad lifetimes histogram: {e}") from None
        return cls(Stats.from_dict(stats), hist)

    def retire(self) -> WorkerReport:
        """What outlives the worker: its counters and lifetimes, no gauges."""
        hist = Histogram()
        hist.merge(self.lifetimes)
        return WorkerReport(self.stats.counters_only(), hist)

    def __add__(self, other: WorkerReport) -> WorkerReport:
        if not isinstance(other, WorkerReport):
            return NotImplemented
        hist = Histogram()
        hist.merge(self.lifetimes)
        hist.merge(other.lifetimes)
        return WorkerReport(self.stats + other.stats, hist)
