# SPDX-License-Identifier: Apache-2.0
"""Compare two benchmark results and flag regressions.

A threshold names a metric and how far it may move in its bad
direction: ``p99=10%`` lets p99 latency grow by up to 10%, ``rps=-5%``
lets throughput fall by up to 5%, and ``errors=0`` allows no new errors
at all. A sign, when given, must point the metric's bad way, so a
threshold cannot silently guard the wrong direction. Latency limits may
also be absolute durations (``p99=200us``).

Small absolute changes are noise, not regressions: two loopback runs
easily differ by a few microseconds, which is a large percentage of a
20 us median. A minimum absolute delta per metric (5 us for latencies by
default, ``--min-delta`` to change it) must also be exceeded before a
change counts either way.

Runs are matched by label (the run name, or the workload description),
so a matrix report can be compared run by run against a baseline report.
A baseline run missing from the new report fails the comparison unless
explicitly allowed, since a row that crashed must not pass as "no
regression".
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from shardnet.common.errors import ConfigError
from shardnet.common.units import parse_duration

from .result import METRICS, RunResult

__all__ = [
    "Comparison",
    "Delta",
    "Threshold",
    "compare_runs",
    "metric_name",
    "parse_min_delta",
    "parse_threshold",
    "render_comparison",
]

_ALIASES = {
    "p50": "p50_us",
    "p90": "p90_us",
    "p99": "p99_us",
    "p999": "p999_us",
    "p99.9": "p999_us",
    "max": "max_us",
    "mean": "mean_us",
    "throughput": "rps",
    "requests": "reqs",
}

DEFAULT_METRICS = ("rps", "p50_us", "p99_us", "p999_us", "errors")
DEFAULT_MIN_DELTA: dict[str, float] = {m: 5.0 for m in METRICS if m.endswith("_us")}

OK = "ok"
REGRESSED = "REGRESSED"
IMPROVED = "improved"
NOISE = "noise"
UNCHECKED = "-"


def metric_name(text: str) -> str:
    """Canonical metric name for ``text`` (``p99`` -> ``p99_us``)."""
    name = text.strip().lower()
    name = _ALIASES.get(name, name)
    if name not in METRICS:
        valid = ", ".join(sorted(set(METRICS) | set(_ALIASES)))
        raise ConfigError(text, f"unknown metric (valid: {valid})")
    return name


def _parse_amount(metric: str, text: str) -> tuple[float, bool]:
    """``(value, relative)`` from ``10%``, ``-5%``, ``200us`` or ``3``."""
    text = text.strip()
    if text.endswith("%"):
        try:
            return float(text[:-1]) / 100, True
        except ValueError:
            raise ConfigError(metric, f"bad percentage {text!r}") from None
    sign = -1.0 if text.startswith("-") else 1.0
    body = text.lstrip("+-")
    try:
        return sign * float(body), False
    except ValueError:
        pass
    if metric.endswith("_us"):
        try:
            return sign * round(parse_duration(body) * 1e6, 6), False
        except ValueError:
            pass
    raise ConfigError(metric, f"bad limit {text!r}")


@dataclass(frozen=True)
class Threshold:
    """How far ``metric`` may move in its bad direction."""

    metric: str
    limit: float  # magnitude: a fraction when relative, else metric units
    relative: bool

    def describe(self) -> str:
        sign = "+" if not METRICS[self.metric] else "-"
        if self.relative:
            return f"{sign}{self.limit * 100:g}%"
        return f"{sign}{self.limit:g}"

    def exceeded(self, base: float, new: float) -> bool:
        """True when ``new`` is worse than ``base`` by more than allowed."""
        worse = base - new if METRICS[self.metric] else new - base
        if worse <= 0:
            return False
        if not self.relative:
            return worse > self.limit
        if base == 0:
            return True
        return worse / abs(base) > self.limit


def parse_threshold(text: str) -> Threshold:
    """Parse ``METRIC=LIMIT``, e.g. ``p99=10%``, ``rps=-5%``, ``errors=0``."""
    name, sep, amount = text.partition("=")
    if not sep:
        raise ConfigError(text, "expected METRIC=LIMIT, e.g. p99=10%")
    metric = metric_name(name)
    value, relative = _parse_amount(metric, amount)
    higher_is_better = METRICS[metric]
    if value < 0 and not higher_is_better:
        raise ConfigError(
            text, f"{metric} regresses when it rises; use a positive limit"
        )
    if value > 0 and higher_is_better and amount.strip().startswith("+"):
        raise ConfigError(
            text, f"{metric} regresses when it falls; use a negative limit"
        )
    return Threshold(metric, abs(value), relative)


def parse_min_delta(text: str) -> tuple[str, float]:
    """Parse ``METRIC=AMOUNT`` (``p99=50us``, ``rps=1000``) for noise."""
    name, sep, amount = text.partition("=")
    if not sep:
        raise ConfigError(text, "expected METRIC=AMOUNT, e.g. p99=20us")
    metric = metric_name(name)
    value, relative = _parse_amount(metric, amount)
    if relative or value < 0:
        raise ConfigError(text, "a minimum delta is a non-negative absolute amount")
    return metric, value


@dataclass(frozen=True)
class Delta:
    """One metric of one run, before and after."""

    run: str
    metric: str
    base: float
    new: float
    threshold: Threshold | None
    status: str

    @property
    def change(self) -> float:
        """Relative change; infinite when the base is zero."""
        if self.base == 0:
            return 0.0 if self.new == 0 else math.copysign(math.inf, self.new)
        return (self.new - self.base) / abs(self.base)


@dataclass
class Comparison:
    deltas: list[Delta]
    missing: list[str]  # runs in the base but not in the new result
    added: list[str]  # runs only in the new result

    @property
    def regressions(self) -> list[Delta]:
        return [d for d in self.deltas if d.status == REGRESSED]

    @property
    def regressed(self) -> bool:
        return bool(self.regressions)

    def failed(self, *, allow_missing: bool = False) -> bool:
        """Regressed, or (unless allowed) a baseline run is missing.

        A matrix row that failed to run is absent from the new report;
        without this check it would drop out of the comparison silently.
        """
        return self.regressed or (bool(self.missing) and not allow_missing)


def _status(
    threshold: Threshold | None, base: float, new: float, min_delta: float
) -> str:
    if threshold is None:
        return UNCHECKED
    worse = threshold.exceeded(base, new)
    # The same limit read in the good direction marks a clear improvement.
    better = threshold.exceeded(new, base)
    if (worse or better) and abs(new - base) <= min_delta:
        return NOISE
    if worse:
        return REGRESSED
    if better:
        return IMPROVED
    return OK


def _pair_runs(
    base: Sequence[RunResult], new: Sequence[RunResult]
) -> tuple[list[tuple[RunResult, RunResult]], list[str], list[str]]:
    if len(base) == 1 and len(new) == 1:
        return [(base[0], new[0])], [], []
    by_label = {r.label: r for r in new}
    pairs = [(b, by_label[b.label]) for b in base if b.label in by_label]
    base_labels = {b.label for b in base}
    missing = [b.label for b in base if b.label not in by_label]
    added = [r.label for r in new if r.label not in base_labels]
    return pairs, missing, added


def compare_runs(
    base: Sequence[RunResult],
    new: Sequence[RunResult],
    thresholds: Sequence[Threshold] = (),
    min_deltas: Mapping[str, float] | None = None,
) -> Comparison:
    """Every shown metric of every matched run, with its verdict.

    ``min_deltas`` overrides :data:`DEFAULT_MIN_DELTA` per metric.
    """
    noise = DEFAULT_MIN_DELTA | dict(min_deltas or {})
    limits = {t.metric: t for t in thresholds}
    shown = list(DEFAULT_METRICS) + [m for m in limits if m not in DEFAULT_METRICS]
    pairs, missing, added = _pair_runs(base, new)
    deltas = []
    for b, n in pairs:
        bm, nm = b.metrics(), n.metrics()
        for metric in shown:
            t = limits.get(metric)
            deltas.append(
                Delta(
                    b.label,
                    metric,
                    bm[metric],
                    nm[metric],
                    t,
                    _status(t, bm[metric], nm[metric], noise.get(metric, 0.0)),
                )
            )
    return Comparison(deltas, missing, added)


def _fmt_value(metric: str, value: float) -> str:
    if metric.endswith("_us") or metric == "mbps":
        return f"{value:,.1f}"
    return f"{value:,.0f}"


def _fmt_change(delta: Delta) -> str:
    change = delta.change
    if math.isinf(change):
        return "new"
    return f"{change * 100:+.1f}%"


def _rows(cmp: Comparison) -> list[list[str]]:
    rows = []
    previous = None
    for d in cmp.deltas:
        rows.append(
            [
                d.run if d.run != previous else "",
                d.metric,
                _fmt_value(d.metric, d.base),
                _fmt_value(d.metric, d.new),
                _fmt_change(d),
                d.threshold.describe() if d.threshold else "",
                d.status,
            ]
        )
        previous = d.run
    return rows


_HEADER = ["run", "metric", "base", "new", "change", "limit", "status"]
_RIGHT = {2, 3, 4, 5}  # numeric columns


def _footer(cmp: Comparison) -> list[str]:
    lines = [f"missing from new: {label}" for label in cmp.missing]
    lines += [f"only in new: {label}" for label in cmp.added]
    n = len(cmp.regressions)
    lines.append(f"{n} regression{'s' if n != 1 else ''}" if n else "no regressions")
    return lines


def render_comparison(cmp: Comparison, fmt: str = "text") -> str:
    """The diff as an aligned text table or a Markdown table."""
    rows = _rows(cmp)
    if fmt == "markdown":
        lines = ["| " + " | ".join(_HEADER) + " |"]
        lines.append(
            "|"
            + "".join("---:|" if i in _RIGHT else "---|" for i in range(len(_HEADER)))
        )
        lines += ["| " + " | ".join(row) + " |" for row in rows]
        return "\n".join([*lines, "", *_footer(cmp)])
    if fmt != "text":
        raise ValueError(f"unknown format {fmt!r} (valid: text, markdown)")
    widths = [max(len(r[i]) for r in [_HEADER, *rows]) for i in range(len(_HEADER))]

    def line(cells: Sequence[str]) -> str:
        return "  ".join(
            c.rjust(w) if i in _RIGHT else c.ljust(w)
            for i, (c, w) in enumerate(zip(cells, widths, strict=True))
        ).rstrip()

    return "\n".join([line(_HEADER), *(line(r) for r in rows), *_footer(cmp)])
