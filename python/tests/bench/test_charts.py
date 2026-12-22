# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.bench.charts import format_us, latency_chart, sparkline
from shardnet.common.histogram import Histogram


@pytest.mark.parametrize(
    ("ns", "text"),
    [
        (0, "0ns"),
        (999, "999ns"),
        (1_000, "1us"),
        (12_345, "12.3us"),
        (3_500_000, "3.5ms"),
        (1_200_000_000, "1.2s"),
    ],
)
def test_format_us(ns: int, text: str) -> None:
    assert format_us(ns) == text


def test_empty_histogram() -> None:
    assert "no samples" in latency_chart(Histogram())


def test_one_row_per_octave_between_min_and_max() -> None:
    h = Histogram([1_000] * 10 + [70_000] * 5)
    lines = latency_chart(h, width=20).splitlines()
    # 1000 ns lies in octave 9 (512-1023 ns) and 70000 ns in octave 16
    # (65536-131071 ns), so rows 9..16 are drawn, empty ones included.
    assert len(lines) == 8
    assert "|" + "█" * 20 + "|" in lines[0]
    assert lines[0].rstrip().endswith("10")
    assert "66.7%" in lines[0]
    assert "100.00%" in lines[-1]
    assert lines[-1].rstrip().endswith(" 5")
    assert all(line.split("|")[1].strip() == "" for line in lines[1:-1])


def test_partial_blocks_and_ascii_mode() -> None:
    h = Histogram([100] * 4 + [300] * 3)
    chart = latency_chart(h, width=2, ascii_only=True)
    assert "█" not in chart
    assert "|##|" in chart
    assert "|#+|" in chart  # 3/4 of 2 columns = 1.5


def test_labels_are_right_aligned() -> None:
    h = Histogram([5, 2_000_000])
    lines = latency_chart(h).splitlines()
    assert len({line.index("|") for line in lines}) == 1


def test_sparkline() -> None:
    assert sparkline([]) == ""
    assert sparkline([0, 0]) == "▁▁"
    assert sparkline([0, 50, 100]) == "▁▅█"
    assert sparkline([1, 2, 3, 4, 5, 6, 7, 8]) == "▂▃▄▅▅▆▇█"
    assert sparkline([10, 5], ascii_only=True) == "#="
    assert sparkline([-5, 10]) == "▁█"
