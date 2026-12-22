# SPDX-License-Identifier: Apache-2.0
"""Terminal charts: a latency distribution and a throughput sparkline.

The latency chart groups the histogram into power-of-two ranges, one row
per octave. Latency spans orders of magnitude, so equal-width bins would
put almost every sample in the first row; octaves keep the shape of both
the body and the tail visible in about a dozen rows.

The sparkline draws one character per second of the run. Both charts
can fall back to plain ASCII for terminals or logs without Unicode.
"""

from __future__ import annotations

from collections.abc import Sequence

from shardnet.common.histogram import Histogram

__all__ = ["format_us", "latency_chart", "sparkline"]

_BLOCKS = "▁▂▃▄▅▆▇█"
_ASCII_LEVELS = "_.-:=+*#"


def format_us(ns: int) -> str:
    """Compact latency label: ``850ns``, ``12us``, ``3.5ms``, ``1.2s``."""
    if ns < 1_000:
        return f"{ns}ns"
    if ns < 1_000_000:
        return f"{ns / 1e3:.3g}us"
    if ns < 1_000_000_000:
        return f"{ns / 1e6:.3g}ms"
    return f"{ns / 1e9:.3g}s"


def latency_chart(hist: Histogram, *, width: int = 40, ascii_only: bool = False) -> str:
    """Bar chart of ``hist`` (nanoseconds) by power-of-two latency range."""
    if not hist:
        return "  (no samples)"
    rows: dict[int, int] = {}
    for low, _high, count in hist.buckets():
        octave = max(low.bit_length() - 1, 0)
        rows[octave] = rows.get(octave, 0) + count
    first, last = min(rows), max(rows)
    peak = max(rows.values())
    labels = [
        (f"{format_us(1 << o if o else 0)} - {format_us((1 << (o + 1)) - 1)}", o)
        for o in range(first, last + 1)
    ]
    label_width = max(len(text) for text, _ in labels)
    full, partial = ("#", "+") if ascii_only else ("█", "▌")
    lines = []
    cumulative = 0
    for text, octave in labels:
        count = rows.get(octave, 0)
        cumulative += count
        scaled = count * width / peak
        bar = full * int(scaled)
        if count and scaled - int(scaled) >= 0.5:
            bar += partial
        share = 100 * count / hist.total
        below = 100 * cumulative / hist.total
        lines.append(
            f"  {text:>{label_width}} |{bar:<{width}}| "
            f"{share:5.1f}% {below:6.2f}% {count}"
        )
    return "\n".join(lines)


def sparkline(values: Sequence[float], *, ascii_only: bool = False) -> str:
    """One character per value, scaled between zero and the maximum."""
    if not values:
        return ""
    levels = _ASCII_LEVELS if ascii_only else _BLOCKS
    top = max(values)
    if top <= 0:
        return levels[0] * len(values)
    steps = len(levels) - 1
    return "".join(levels[round(max(v, 0) / top * steps)] for v in values)
