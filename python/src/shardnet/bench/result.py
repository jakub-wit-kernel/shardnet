# SPDX-License-Identifier: Apache-2.0
"""The outcome of one benchmark run and its machine-readable forms.

:class:`RunResult` pairs the :class:`~shardnet.bench.workload.Workload`
with the merged :class:`~shardnet.bench.stats.RecorderSnapshot` and
derives the headline metrics from them. :meth:`RunResult.result_line`
prints them in exactly the format of ``snbench``'s last line, so scripts
written for the C tool (``scripts/bench.sh`` evaluates the ``key=value``
pairs) parse either tool's output.

The JSON form keeps everything, histograms and time series included, so
a saved run can be re-rendered or compared later without loss. It also
carries the per-second summaries (throughput, p50, p99, errors) ready
for plotting; they are derived data and ignored when loading.
"""

from __future__ import annotations

import dataclasses
import datetime as dt
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from shardnet.common.config import build, to_dict
from shardnet.common.errors import ConfigError

from .stats import RecorderSnapshot
from .workload import Workload

__all__ = ["FORMAT_VERSION", "METRICS", "RunResult", "load_runs"]

FORMAT_VERSION = 1

# Metric name -> True when a larger value is better. Compare uses this to
# decide which direction of change is a regression.
METRICS: dict[str, bool] = {
    "rps": True,
    "mbps": True,
    "reqs": True,
    "p50_us": False,
    "p90_us": False,
    "p99_us": False,
    "p999_us": False,
    "max_us": False,
    "mean_us": False,
    "errors": False,
    "lost": False,
}


def _now_iso() -> str:
    return dt.datetime.now(dt.UTC).isoformat(timespec="seconds")


@dataclass
class RunResult:
    """One finished run: what was asked for and what happened."""

    workload: Workload
    stats: RecorderSnapshot
    name: str = ""
    started_at: str = field(default_factory=_now_iso)

    @property
    def label(self) -> str:
        return self.name or self.workload.label()

    def _rate(self, count: float) -> float:
        secs = self.stats.elapsed_s
        return count / secs if secs > 0 else 0.0

    def _pct_us(self, p: float) -> float:
        return self.stats.hist.percentile(p) / 1e3

    def metrics(self) -> dict[str, float]:
        """Headline numbers, keyed as in the RESULT line where they overlap."""
        st = self.stats
        h = st.hist
        return {
            "reqs": float(st.requests),
            "rps": self._rate(st.requests),
            "mbps": self._rate(st.bytes) / 1e6,
            "p50_us": self._pct_us(50),
            "p90_us": self._pct_us(90),
            "p99_us": self._pct_us(99),
            "p999_us": self._pct_us(99.9),
            "max_us": (h.max or 0) / 1e3 if h.total else 0.0,
            "mean_us": h.mean() / 1e3,
            "errors": float(st.error_total),
            "lost": float(st.lost),
        }

    def result_line(self) -> str:
        """``RESULT ...`` exactly as ``snbench`` prints it."""
        w = self.workload
        m = self.metrics()
        return (
            f"RESULT proto={w.proto} conns={w.conns} size={w.size} "
            f"depth={w.effective_depth} reqs={self.stats.requests} "
            f"rps={m['rps']:.0f} mbps={m['mbps']:.1f} "
            f"p50_us={m['p50_us']:.1f} p99_us={m['p99_us']:.1f} "
            f"p999_us={m['p999_us']:.1f} errors={self.stats.error_total} "
            f"lost={self.stats.lost}"
        )

    @property
    def ok(self) -> bool:
        """snbench's exit rule: some requests completed and no errors."""
        return self.stats.requests > 0 and self.stats.error_total == 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": FORMAT_VERSION,
            "name": self.name,
            "label": self.label,
            "started_at": self.started_at,
            "workload": to_dict(self.workload),
            "metrics": self.metrics(),
            "series": [dataclasses.asdict(s) for s in self.stats.series.summaries()],
            "stats": self.stats.to_dict(),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> RunResult:
        if not isinstance(data, Mapping):
            raise ValueError("a run must be a JSON object")
        version = data.get("version", FORMAT_VERSION)
        if version != FORMAT_VERSION:
            raise ValueError(f"unsupported result format version {version!r}")
        try:
            workload = build(Workload, data.get("workload", {}), path="workload")
        except ConfigError as e:
            raise ValueError(str(e)) from None
        return cls(
            workload=workload,
            stats=RecorderSnapshot.from_dict(data.get("stats", {})),
            name=str(data.get("name", "")),
            started_at=str(data.get("started_at", "")),
        )


def load_runs(data: Any) -> list[RunResult]:
    """Runs from a parsed JSON document: one run, or a report of many."""
    if isinstance(data, Mapping) and "runs" in data:
        runs = data["runs"]
        if not isinstance(runs, list):
            raise ValueError("'runs' must be a list")
        return [RunResult.from_dict(r) for r in runs]
    return [RunResult.from_dict(data)]
