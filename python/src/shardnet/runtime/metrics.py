# SPDX-License-Identifier: Apache-2.0
"""Prometheus-style metrics with text exposition format 0.0.4.

:class:`Counter` and :class:`Gauge` hold plain numbers, optionally split
by labels. A :class:`Registry` collects them, along with *collectors*:
callables that produce :class:`MetricFamily` values at scrape time, which
is how figures owned by someone else (a worker's
:class:`~shardnet.runtime.stats.Stats`) are exported without copying
them into metric objects on every change.

:class:`Histogram` wraps the log-linear
:class:`shardnet.common.histogram.Histogram`, so series from different
worker processes merge exactly and percentiles stay available; the
Prometheus ``le`` buckets are derived from it at scrape time.

Metrics are updated from one event loop and need no locking. The number
of label combinations per metric is capped (``max_series``), so a label
fed from peer-controlled data cannot grow memory without bound.
"""

from __future__ import annotations

import itertools
import math
import re
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from typing import Generic, NamedTuple, TypeVar

from shardnet.common.histogram import Histogram as LogLinearHistogram

__all__ = [
    "CONTENT_TYPE",
    "DEFAULT_BUCKETS",
    "Counter",
    "Gauge",
    "Histogram",
    "MetricFamily",
    "Registry",
    "Sample",
    "render",
]

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

_NAME_RE = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
_LABEL_RE = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
_KINDS = ("counter", "gauge", "histogram", "summary", "untyped")

DEFAULT_BUCKETS = (
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05,
    0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
)  # fmt: skip
"""Latency buckets in seconds, from half a millisecond to ten seconds."""


class Sample(NamedTuple):
    """One line of exposition: a series name, its labels and a value."""

    name: str
    labels: tuple[tuple[str, str], ...]
    value: float


class MetricFamily(NamedTuple):
    """All series of one metric, as rendered under one HELP/TYPE header."""

    name: str
    kind: str
    help: str
    samples: list[Sample]


def check_name(name: str) -> str:
    if not _NAME_RE.fullmatch(name):
        raise ValueError(f"invalid metric name {name!r}")
    return name


def check_label_names(
    names: Sequence[str], reserved: Sequence[str] = ()
) -> tuple[str, ...]:
    out = tuple(names)
    for label in out:
        if not _LABEL_RE.fullmatch(label) or label.startswith("__"):
            raise ValueError(f"invalid label name {label!r}")
        if label in reserved:
            raise ValueError(f"label name {label!r} is reserved")
    if len(set(out)) != len(out):
        raise ValueError(f"duplicate label names in {out!r}")
    return out


C = TypeVar("C")


class _Metric(Generic[C]):
    """Label handling shared by every metric type; ``C`` is the child."""

    kind = "untyped"
    _reserved_labels: tuple[str, ...] = ()

    def __init__(
        self,
        name: str,
        help: str,
        labelnames: Sequence[str] = (),
        *,
        registry: Registry | None = None,
        max_series: int = 10_000,
    ) -> None:
        self.name = check_name(name)
        self.help = help
        self.labelnames = check_label_names(labelnames, self._reserved_labels)
        self.max_series = max_series
        self._children: dict[tuple[str, ...], C] = {}
        if not self.labelnames:
            self._children[()] = self._new_child()
        if registry is not None:
            registry.register(self)

    def _new_child(self) -> C:
        raise NotImplementedError

    def labels(self, *values: object, **named: object) -> C:
        """The series for these label values, created on first use."""
        if named:
            if values:
                raise TypeError("pass label values by position or by name, not both")
            if set(named) != set(self.labelnames):
                raise ValueError(f"{self.name} takes labels {self.labelnames!r}")
            values = tuple(named[n] for n in self.labelnames)
        if len(values) != len(self.labelnames):
            want, got = len(self.labelnames), len(values)
            raise ValueError(f"{self.name} takes {want} label values, got {got}")
        key = tuple(str(v) for v in values)
        child = self._children.get(key)
        if child is None:
            if len(self._children) >= self.max_series:
                raise ValueError(f"{self.name}: more than {self.max_series} series")
            child = self._children[key] = self._new_child()
        return child

    def remove(self, *values: object) -> None:
        """Forget one series (for example a worker that no longer exists)."""
        self._children.pop(tuple(str(v) for v in values), None)

    def _default(self) -> C:
        if self.labelnames:
            raise ValueError(f"{self.name} has labels; use .labels(...) first")
        return self._children[()]

    def _series(self) -> Iterable[tuple[tuple[tuple[str, str], ...], C]]:
        for key, child in self._children.items():
            yield tuple(zip(self.labelnames, key, strict=True)), child

    def collect(self) -> MetricFamily:
        raise NotImplementedError


class _Value:
    __slots__ = ("value",)

    def __init__(self) -> None:
        self.value = 0.0


class CounterChild(_Value):
    """One counter series."""

    __slots__ = ()

    def inc(self, amount: float = 1.0) -> None:
        if amount < 0:
            raise ValueError("counters only go up")
        self.value += amount


class GaugeChild(_Value):
    """One gauge series."""

    __slots__ = ()

    def set(self, value: float) -> None:
        self.value = float(value)

    def inc(self, amount: float = 1.0) -> None:
        self.value += amount

    def dec(self, amount: float = 1.0) -> None:
        self.value -= amount


class Counter(_Metric[CounterChild]):
    """A value that only goes up. By convention its name ends in ``_total``."""

    kind = "counter"

    def _new_child(self) -> CounterChild:
        return CounterChild()

    def inc(self, amount: float = 1.0) -> None:
        self._default().inc(amount)

    @property
    def value(self) -> float:
        return self._default().value

    def collect(self) -> MetricFamily:
        samples = [Sample(self.name, labels, c.value) for labels, c in self._series()]
        return MetricFamily(self.name, self.kind, self.help, samples)


class Gauge(_Metric[GaugeChild]):
    """A value that goes up and down."""

    kind = "gauge"

    def _new_child(self) -> GaugeChild:
        return GaugeChild()

    def set(self, value: float) -> None:
        self._default().set(value)

    def inc(self, amount: float = 1.0) -> None:
        self._default().inc(amount)

    def dec(self, amount: float = 1.0) -> None:
        self._default().dec(amount)

    @property
    def value(self) -> float:
        return self._default().value

    def collect(self) -> MetricFamily:
        samples = [Sample(self.name, labels, c.value) for labels, c in self._series()]
        return MetricFamily(self.name, self.kind, self.help, samples)


class HistogramChild:
    """One histogram series: a log-linear histogram of scaled integers.

    Observations are recorded as ``round(value / unit)``, so ``unit`` is
    the resolution (a microsecond by default, for values in seconds).
    """

    __slots__ = ("hist", "unit")

    def __init__(self, unit: float) -> None:
        self.hist = LogLinearHistogram()
        self.unit = unit

    def observe(self, value: float) -> None:
        if not value >= 0 or math.isinf(value):
            raise ValueError(f"cannot observe {value!r}")
        self.hist.record(round(value / self.unit))

    def merge(self, other: LogLinearHistogram) -> None:
        """Fold in a histogram recorded elsewhere with the same unit."""
        self.hist.merge(other)

    @contextmanager
    def time(self) -> Iterator[None]:
        """Observe the duration of the ``with`` block in seconds."""
        started = time.perf_counter()
        try:
            yield
        finally:
            self.observe(time.perf_counter() - started)

    @property
    def count(self) -> int:
        return self.hist.total

    @property
    def sum(self) -> float:
        return self.hist.sum * self.unit

    def percentile(self, p: float) -> float:
        return self.hist.percentile(p) * self.unit

    def cumulative(self, bounds: Sequence[float]) -> list[int]:
        """Samples at or below each bound, as Prometheus ``le`` buckets.

        A log-linear bucket counts toward the first bound at or above its
        lowest value, so a sample may land up to one bucket width (about
        3%) below its true bound; values under 32 units are exact.
        """
        counts = [0] * len(bounds)
        i = 0
        for low, _, n in self.hist.buckets():
            while i < len(bounds) and low * self.unit > bounds[i]:
                i += 1
            if i == len(bounds):
                break
            counts[i] += n
        running = 0
        for i, n in enumerate(counts):
            running += n
            counts[i] = running
        return counts


class Histogram(_Metric[HistogramChild]):
    """Distribution of observations, exported with cumulative buckets."""

    kind = "histogram"
    _reserved_labels = ("le",)

    def __init__(
        self,
        name: str,
        help: str,
        labelnames: Sequence[str] = (),
        *,
        buckets: Sequence[float] = DEFAULT_BUCKETS,
        unit: float = 1e-6,
        registry: Registry | None = None,
        max_series: int = 10_000,
    ) -> None:
        bounds = tuple(float(b) for b in buckets)
        if not bounds or any(not math.isfinite(b) for b in bounds):
            raise ValueError("histogram buckets must be finite and non-empty")
        if any(a >= b for a, b in itertools.pairwise(bounds)):
            raise ValueError("histogram buckets must increase strictly")
        if not unit > 0:
            raise ValueError("histogram unit must be positive")
        self.buckets = bounds
        self.unit = unit
        super().__init__(
            name, help, labelnames, registry=registry, max_series=max_series
        )

    def _new_child(self) -> HistogramChild:
        return HistogramChild(self.unit)

    def observe(self, value: float) -> None:
        self._default().observe(value)

    def time(self) -> AbstractContextManager[None]:
        return self._default().time()

    def merge(self, other: LogLinearHistogram) -> None:
        self._default().merge(other)

    def collect(self) -> MetricFamily:
        samples: list[Sample] = []
        for labels, child in self._series():
            counts = child.cumulative(self.buckets)
            for bound, n in zip(self.buckets, counts, strict=True):
                le = (*labels, ("le", format_value(bound)))
                samples.append(Sample(f"{self.name}_bucket", le, n))
            inf = (*labels, ("le", "+Inf"))
            samples.append(Sample(f"{self.name}_bucket", inf, child.count))
            samples.append(Sample(f"{self.name}_sum", labels, child.sum))
            samples.append(Sample(f"{self.name}_count", labels, child.count))
        return MetricFamily(self.name, self.kind, self.help, samples)


Collector = Callable[[], Iterable[MetricFamily]]


class Registry:
    """Metrics and collectors exported together, in registration order."""

    def __init__(self) -> None:
        self._metrics: dict[str, _Metric[object]] = {}
        self._collectors: list[Collector] = []

    def register(self, metric: _Metric[C]) -> None:
        if metric.name in self._metrics:
            raise ValueError(f"metric {metric.name!r} is already registered")
        self._metrics[metric.name] = metric  # type: ignore[assignment]

    def unregister(self, name: str) -> None:
        self._metrics.pop(name, None)

    def get(self, name: str) -> _Metric[object] | None:
        return self._metrics.get(name)

    def add_collector(self, collector: Collector) -> None:
        """Call ``collector`` at every scrape for extra families."""
        self._collectors.append(collector)

    def remove_collector(self, collector: Collector) -> None:
        self._collectors.remove(collector)

    def collect(self) -> list[MetricFamily]:
        families = [m.collect() for m in self._metrics.values()]
        for collector in self._collectors:
            families.extend(collector())
        seen: set[str] = set()
        for fam in families:
            if fam.name in seen:
                raise ValueError(f"metric family {fam.name!r} reported twice")
            seen.add(fam.name)
        return families

    def render(self) -> str:
        return render(self.collect())


def render(families: Iterable[MetricFamily]) -> str:
    """Prometheus text exposition format, version 0.0.4."""
    lines: list[str] = []
    for fam in families:
        if fam.kind not in _KINDS:
            raise ValueError(f"unknown metric type {fam.kind!r}")
        if fam.help:
            lines.append(f"# HELP {fam.name} {_escape_help(fam.help)}")
        lines.append(f"# TYPE {fam.name} {fam.kind}")
        lines.extend(_sample_line(s) for s in fam.samples)
    return "\n".join(lines) + "\n" if lines else ""


def labels_text(labels: Iterable[tuple[str, str]] | Mapping[str, str]) -> str:
    pairs = labels.items() if isinstance(labels, Mapping) else labels
    inner = ",".join(f'{k}="{_escape_label(v)}"' for k, v in pairs)
    return "{" + inner + "}" if inner else ""


def format_value(value: float) -> str:
    if math.isnan(value):
        return "NaN"
    if math.isinf(value):
        return "+Inf" if value > 0 else "-Inf"
    if float(value).is_integer() and abs(value) < 2**53:
        return str(int(value))
    return repr(float(value))


def _sample_line(sample: Sample) -> str:
    return f"{sample.name}{labels_text(sample.labels)} {format_value(sample.value)}"


def _escape_help(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n")


def _escape_label(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')
