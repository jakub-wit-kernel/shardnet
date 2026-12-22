# SPDX-License-Identifier: Apache-2.0
"""Recording of latencies, errors and reply codes during a run.

A :class:`Recorder` belongs to one event loop (one worker process) and is
written from protocol callbacks, so recording is a handful of attribute
updates with no locking. Like ``snbench``, it ignores everything outside
the measurement window: the warm-up phase opens connections and fills
caches, and replies that arrive after the end are dropped.

Errors are grouped into the few categories an operator acts on
differently (:class:`ErrorKind`). UDP losses are counted separately, as
``snbench`` does, because a lost datagram is expected under load and is
not an error of the client or the server.
"""

from __future__ import annotations

import enum
import time
from collections.abc import Callable, Mapping
from typing import Any

from shardnet.common.histogram import Histogram

from .series import TimeSeries

__all__ = ["ErrorKind", "Phase", "Recorder", "RecorderSnapshot"]


class ErrorKind(enum.Enum):
    """Why a request or connection failed."""

    CONNECT = "connect"  # could not establish a connection
    TIMEOUT = "timeout"  # no reply within the request timeout
    PROTOCOL = "protocol"  # the reply violated the protocol
    CLOSED = "closed"  # the peer closed with requests outstanding


class Phase(enum.IntEnum):
    WARMUP = 0
    MEASURE = 1
    DONE = 2


def empty_errors() -> dict[str, int]:
    return {k.value: 0 for k in ErrorKind}


class Recorder:
    """Accumulates one worker's results; only the MEASURE phase counts."""

    __slots__ = (
        "_clock",
        "bytes",
        "codes",
        "connects",
        "errors",
        "hist",
        "lost",
        "measure_end_ns",
        "measure_start_ns",
        "phase",
        "requests",
        "series",
    )

    def __init__(self, clock: Callable[[], int] = time.monotonic_ns) -> None:
        self._clock = clock
        self.phase = Phase.WARMUP
        self.hist = Histogram()
        self.series = TimeSeries()
        self.requests = 0
        self.bytes = 0
        self.lost = 0
        self.errors = empty_errors()
        self.codes: dict[str, int] = {}
        self.connects = 0
        self.measure_start_ns = 0
        self.measure_end_ns = 0

    @property
    def measuring(self) -> bool:
        return self.phase is Phase.MEASURE

    def start_measuring(self, now_ns: int | None = None) -> None:
        self.measure_start_ns = self._clock() if now_ns is None else now_ns
        self.phase = Phase.MEASURE

    def finish(self, now_ns: int | None = None) -> None:
        if self.phase is Phase.MEASURE:
            self.measure_end_ns = self._clock() if now_ns is None else now_ns
        self.phase = Phase.DONE

    @property
    def elapsed_s(self) -> float:
        if self.measure_end_ns <= self.measure_start_ns:
            return 0.0
        return (self.measure_end_ns - self.measure_start_ns) / 1e9

    def record(self, latency_ns: int, now_ns: int, code: str = "ok") -> None:
        """One completed request; ``latency_ns`` is clamped at zero."""
        if self.phase is not Phase.MEASURE:
            return
        latency_ns = max(latency_ns, 0)
        self.requests += 1
        self.hist.record(latency_ns)
        self.codes[code] = self.codes.get(code, 0) + 1
        self.series.record(now_ns - self.measure_start_ns, latency_ns)

    def record_bytes(self, nbytes: int, now_ns: int) -> None:
        if self.phase is Phase.MEASURE:
            self.bytes += nbytes
            self.series.record_bytes(now_ns - self.measure_start_ns, nbytes)

    def record_error(self, kind: ErrorKind, now_ns: int | None = None) -> None:
        if self.phase is not Phase.MEASURE:
            return
        now = self._clock() if now_ns is None else now_ns
        self.errors[kind.value] += 1
        self.series.record_error(now - self.measure_start_ns)

    def record_connect(self) -> None:
        """A connection was established; counted in every phase, since
        reconnects during the warm-up also tell of a struggling server."""
        self.connects += 1

    def record_lost(self, count: int = 1, now_ns: int | None = None) -> None:
        if self.phase is Phase.MEASURE:
            now = self._clock() if now_ns is None else now_ns
            self.lost += count
            self.series.record_lost(now - self.measure_start_ns, count)

    def snapshot(self) -> RecorderSnapshot:
        """Immutable copy of the totals, ready to merge or serialise."""
        return RecorderSnapshot(
            elapsed_s=self.elapsed_s,
            requests=self.requests,
            bytes=self.bytes,
            lost=self.lost,
            errors=dict(self.errors),
            codes=dict(self.codes),
            connects=self.connects,
            hist=self.hist,
            series=self.series,
        )


class RecorderSnapshot:
    """Totals of one or more workers. Merging sums everything but time."""

    __slots__ = (
        "bytes",
        "codes",
        "connects",
        "elapsed_s",
        "errors",
        "hist",
        "interrupted",
        "last_error",
        "lost",
        "requests",
        "series",
        "unsent",
    )

    def __init__(
        self,
        *,
        elapsed_s: float = 0.0,
        requests: int = 0,
        bytes: int = 0,
        lost: int = 0,
        errors: Mapping[str, int] | None = None,
        codes: Mapping[str, int] | None = None,
        connects: int = 0,
        hist: Histogram | None = None,
        series: TimeSeries | None = None,
        last_error: str = "",
        unsent: int = 0,
        interrupted: bool = False,
    ) -> None:
        self.elapsed_s = elapsed_s
        self.last_error = last_error
        self.unsent = unsent  # open loop: due by the end but never sent
        self.interrupted = interrupted  # stopped early by a signal
        self.requests = requests
        self.bytes = bytes
        self.lost = lost
        self.errors = empty_errors() | dict(errors or {})
        self.codes = dict(codes or {})
        self.connects = connects
        self.hist = Histogram()
        if hist is not None:
            self.hist.merge(hist)
        self.series = TimeSeries()
        if series is not None:
            self.series.merge(series)

    @property
    def error_total(self) -> int:
        return sum(self.errors.values())

    def merge(self, other: RecorderSnapshot) -> None:
        """Fold in another worker; workers run concurrently, so take max time."""
        self.elapsed_s = max(self.elapsed_s, other.elapsed_s)
        self.requests += other.requests
        self.bytes += other.bytes
        self.lost += other.lost
        self.connects += other.connects
        self.unsent += other.unsent
        self.interrupted = self.interrupted or other.interrupted
        for k, v in other.errors.items():
            self.errors[k] = self.errors.get(k, 0) + v
        for k, v in other.codes.items():
            self.codes[k] = self.codes.get(k, 0) + v
        self.hist.merge(other.hist)
        self.series.merge(other.series)
        self.last_error = self.last_error or other.last_error

    def to_dict(self) -> dict[str, Any]:
        return {
            "elapsed_s": self.elapsed_s,
            "requests": self.requests,
            "bytes": self.bytes,
            "lost": self.lost,
            "errors": dict(self.errors),
            "codes": dict(self.codes),
            "connects": self.connects,
            "hist": self.hist.to_dict(),
            "series": self.series.to_dict(),
            "last_error": self.last_error,
            "unsent": self.unsent,
            "interrupted": self.interrupted,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> RecorderSnapshot:
        try:
            return cls(
                elapsed_s=float(data.get("elapsed_s", 0.0)),
                requests=int(data.get("requests", 0)),
                bytes=int(data.get("bytes", 0)),
                lost=int(data.get("lost", 0)),
                errors={str(k): int(v) for k, v in data.get("errors", {}).items()},
                codes={str(k): int(v) for k, v in data.get("codes", {}).items()},
                connects=int(data.get("connects", 0)),
                hist=Histogram.from_dict(data.get("hist", {})),
                series=TimeSeries.from_dict(data.get("series", [])),
                last_error=str(data.get("last_error", "")),
                unsent=int(data.get("unsent", 0)),
                interrupted=bool(data.get("interrupted", False)),
            )
        except (AttributeError, TypeError) as e:
            raise ValueError(f"malformed stats: {e}") from None
