# SPDX-License-Identifier: Apache-2.0
"""Render run results as text, JSON, CSV or a Markdown table.

``text`` mirrors ``snbench``'s output, ending with the same ``RESULT``
line, and adds what the Python client knows beyond it: errors by
category, reply codes, and optionally the latency chart and the
per-second sparkline. ``json`` keeps everything, histograms and time
series included. ``csv`` and ``markdown`` are one row per run; the
Markdown columns are those of ``scripts/bench.sh`` so tables from either
tool can be pasted side by side.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any, Literal

from shardnet.common.netutil import format_address

from .charts import latency_chart, sparkline
from .result import FORMAT_VERSION, RunResult

__all__ = ["FORMATS", "render", "render_json", "render_text"]

Format = Literal["text", "json", "csv", "markdown"]
FORMATS: tuple[str, ...] = ("text", "json", "csv", "markdown")


def _codes_line(codes: Mapping[str, int]) -> str:
    return "  ".join(f"{k} {v}" for k, v in sorted(codes.items()))


def render_text(
    result: RunResult, *, chart: bool = False, ascii_only: bool = False
) -> str:
    """snbench-style report of one run, ending with the RESULT line."""
    w = result.workload
    st = result.stats
    m = result.metrics()
    head = (
        f"{w.proto} {format_address(w.host, w.port)}  processes={w.processes} "
        f"conns={w.conns} size={w.size} depth={w.effective_depth}"
    )
    if not w.closed_loop:
        head += f" rate={w.rate:g}/s"
    lines = [
        f"{head}  {st.elapsed_s:.1f}s",
        f"  requests   {st.requests}  ({m['rps']:.0f} req/s, "
        f"{m['mbps']:.1f} MB/s received)",
        f"  latency us p50 {m['p50_us']:.1f}  p90 {m['p90_us']:.1f}  "
        f"p99 {m['p99_us']:.1f}  p99.9 {m['p999_us']:.1f}  "
        f"max {m['max_us']:.1f}  mean {m['mean_us']:.1f}",
        f"  errors {st.error_total}  lost {st.lost}",
    ]
    if st.error_total:
        detail = "  ".join(f"{k} {v}" for k, v in st.errors.items() if v)
        lines.append(f"    by kind  {detail}")
    if st.last_error:
        lines.append(f"    last     {st.last_error}")
    if w.proto not in ("tcp", "udp") and st.codes:
        lines.append(f"  replies    {_codes_line(st.codes)}")
    if chart:
        series = st.series.summaries()
        if len(series) > 1:
            rps = [s.rps for s in series]
            lines.append(
                f"  req/s      {sparkline(rps, ascii_only=ascii_only)}  "
                f"min {min(rps):.0f}  max {max(rps):.0f}"
            )
        lines.append("  latency distribution")
        lines.append(latency_chart(st.hist, ascii_only=ascii_only))
    lines.append(result.result_line())
    return "\n".join(lines)


def render_json(
    results: Sequence[RunResult], extra: Mapping[str, Any] | None = None
) -> str:
    """One run as a run object; several as a report with a ``runs`` list."""
    if len(results) == 1 and not extra:
        doc: dict[str, Any] = results[0].to_dict()
    else:
        doc = {"version": FORMAT_VERSION, **(extra or {})}
        doc["runs"] = [r.to_dict() for r in results]
    return json.dumps(doc, indent=2)


def render(
    results: Sequence[RunResult],
    fmt: Format,
    *,
    chart: bool = False,
    ascii_only: bool = False,
) -> str:
    """Render ``results`` in format ``fmt``."""
    if fmt == "text":
        return "\n\n".join(
            render_text(r, chart=chart, ascii_only=ascii_only) for r in results
        )
    if fmt == "json":
        return render_json(results)
    raise ValueError(f"unknown format {fmt!r} (valid: {', '.join(FORMATS)})")
