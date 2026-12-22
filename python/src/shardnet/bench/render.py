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

import csv
import io
import json
from collections.abc import Mapping, Sequence
from typing import Any, Literal

from shardnet.common.netutil import format_address

from .charts import latency_chart, sparkline
from .result import FORMAT_VERSION, RunResult
from .series import SlotSummary
from .stats import ErrorKind

__all__ = [
    "CSV_COLUMNS",
    "FORMATS",
    "SERIES_COLUMNS",
    "progress_line",
    "render",
    "render_csv",
    "render_json",
    "render_markdown",
    "render_series_csv",
    "render_text",
]

Format = Literal["text", "json", "csv", "markdown"]
FORMATS: tuple[str, ...] = ("text", "json", "csv", "markdown")


def _codes_line(codes: Mapping[str, int]) -> str:
    return "  ".join(f"{k} {v}" for k, v in sorted(codes.items()))


def progress_line(summary: SlotSummary, tag: str = "") -> str:
    """One live line per second: ``[w0] 3s  12,345 req/s  p50 ...``."""
    prefix = f"[{tag}] " if tag else ""
    line = (
        f"{prefix}{summary.second + 1}s  {summary.rps:,.0f} req/s  "
        f"p50 {summary.p50_us:.1f}us  p99 {summary.p99_us:.1f}us  "
        f"errors {summary.errors}"
    )
    return line + (f"  lost {summary.lost}" if summary.lost else "")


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
        f"{head}  {st.elapsed_s:.1f}s" + ("  (interrupted)" if st.interrupted else ""),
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
    if not w.closed_loop:
        lines.append(
            f"  open loop  offered {w.rate:g} req/s, achieved {m['rps']:.0f} req/s, "
            f"unsent {st.unsent}"
        )
        if st.unsent:
            lines.append(
                "    the target fell behind the offered rate; latency includes "
                "queueing and unsent requests are not in it"
            )
    if st.connects > w.conns:
        lines.append(f"  reconnects {st.connects - w.conns}")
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


CSV_COLUMNS = (
    "name",
    "proto",
    "host",
    "port",
    "conns",
    "depth",
    "size",
    "rate",
    "processes",
    "duration",
    "reqs",
    "rps",
    "mbps",
    "p50_us",
    "p90_us",
    "p99_us",
    "p999_us",
    "max_us",
    "mean_us",
    "errors",
    "lost",
    "connects",
    *(k.value for k in ErrorKind),
)


def render_csv(results: Sequence[RunResult]) -> str:
    """One CSV row per run, with a header; numbers are not localised."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(CSV_COLUMNS)
    for r in results:
        w = r.workload
        m = r.metrics()
        writer.writerow(
            [
                r.name,
                w.proto,
                w.host,
                w.port,
                w.conns,
                w.effective_depth,
                w.size,
                f"{w.rate:g}",
                w.processes,
                f"{r.stats.elapsed_s:.3f}",
                r.stats.requests,
                f"{m['rps']:.1f}",
                f"{m['mbps']:.3f}",
                *(f"{m[k]:.1f}" for k in ("p50_us", "p90_us", "p99_us", "p999_us")),
                f"{m['max_us']:.1f}",
                f"{m['mean_us']:.1f}",
                r.stats.error_total,
                r.stats.lost,
                r.stats.connects,
                *(r.stats.errors.get(k.value, 0) for k in ErrorKind),
            ]
        )
    return out.getvalue()


SERIES_COLUMNS = (
    "run",
    "second",
    "rps",
    "mbps",
    "p50_us",
    "p99_us",
    "errors",
    "lost",
)


def render_series_csv(results: Sequence[RunResult]) -> str:
    """Per-second rows of every run, for plotting throughput over time."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(SERIES_COLUMNS)
    for r in results:
        for s in r.stats.series.summaries():
            writer.writerow(
                [
                    r.label,
                    s.second,
                    f"{s.rps:.0f}",
                    f"{s.mbps:.3f}",
                    f"{s.p50_us:.1f}",
                    f"{s.p99_us:.1f}",
                    s.errors,
                    s.lost,
                ]
            )
    return out.getvalue()


def _num(value: float) -> str:
    """README style: thousands separators, one decimal only below 100."""
    return f"{value:.1f}" if abs(value) < 100 else f"{value:,.0f}"


def _table(header: Sequence[str], rows: Sequence[Sequence[str]]) -> list[str]:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(row) + " |" for row in rows]
    return lines


def render_markdown(results: Sequence[RunResult], *, series: bool = False) -> str:
    """The ``scripts/bench.sh`` table, plus run names and rates when used.

    With ``series``, each run also gets a per-second table.
    """
    named = any(r.name for r in results)
    open_loop = any(not r.workload.closed_loop for r in results)
    header = ["proto", "conns", "size", "depth"]
    if open_loop:
        header.append("rate")
    header += ["req/s", "MB/s", "p50 µs", "p99 µs", "p99.9 µs", "errors"]
    if named:
        header.insert(0, "run")
    rows = []
    for r in results:
        w = r.workload
        m = r.metrics()
        row = [w.proto, str(w.conns), str(w.size), str(w.effective_depth)]
        if open_loop:
            row.append(f"{w.rate:g}" if w.rate else "closed")
        row += [_num(m[k]) for k in ("rps", "mbps", "p50_us", "p99_us", "p999_us")]
        row.append(str(r.stats.error_total + r.stats.lost))
        if named:
            row.insert(0, r.label)
        rows.append(row)
    lines = _table(header, rows)
    if series:
        for r in results:
            summaries = r.stats.series.summaries()
            if not summaries:
                continue
            lines += ["", f"**{r.label}**, per second:", ""]
            lines += _table(
                ["second", "req/s", "MB/s", "p50 µs", "p99 µs", "errors"],
                [
                    [
                        str(s.second),
                        _num(s.rps),
                        _num(s.mbps),
                        _num(s.p50_us),
                        _num(s.p99_us),
                        str(s.errors),
                    ]
                    for s in summaries
                ],
            )
    return "\n".join(lines)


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
    if fmt == "csv":
        return render_csv(results)
    if fmt == "markdown":
        return render_markdown(results, series=len(results) == 1)
    raise ValueError(f"unknown format {fmt!r} (valid: {', '.join(FORMATS)})")
