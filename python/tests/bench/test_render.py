# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import csv
import io
import json

import pytest

from shardnet.bench.render import (
    CSV_COLUMNS,
    SERIES_COLUMNS,
    progress_line,
    render,
    render_json,
    render_markdown,
    render_series_csv,
    render_text,
)
from shardnet.bench.result import RunResult, load_runs
from shardnet.bench.series import SlotSummary
from shardnet.bench.stats import ErrorKind, Recorder
from shardnet.bench.workload import Workload

S = 1_000_000_000


def make_result(seconds: int = 3, **changes: object) -> RunResult:
    rec = Recorder(lambda: 0)
    rec.start_measuring(0)
    for sec in range(seconds):
        for i in range(100 * (sec + 1)):
            rec.record(1_000 + i * 10, sec * S, "200" if i % 10 else "503")
    rec.record_bytes(600 * 64, 0)
    rec.finish(seconds * S)
    w = Workload(**changes)  # type: ignore[arg-type]
    return RunResult(w, rec.snapshot(), name="r1")


def test_text_mirrors_snbench() -> None:
    lines = render_text(make_result(conns=8, depth=4)).splitlines()
    assert lines[0] == "tcp 127.0.0.1:7000  processes=1 conns=8 size=64 depth=4  3.0s"
    assert lines[1] == "  requests   600  (200 req/s, 0.0 MB/s received)"
    assert lines[2].startswith("  latency us p50 ")
    assert "  max " in lines[2]
    assert "  mean " in lines[2]
    assert lines[3] == "  errors 0  lost 0"
    assert lines[-1].startswith("RESULT proto=tcp conns=8 size=64 depth=4 reqs=600 ")


def test_text_shows_open_loop_rate_and_reply_codes() -> None:
    text = render_text(make_result(proto="http", rate=250))
    assert "rate=250/s" in text
    assert "  replies    200 540  503 60" in text


def test_text_breaks_errors_down_by_kind() -> None:
    r = make_result()
    r.stats.errors[ErrorKind.TIMEOUT.value] = 2
    r.stats.errors[ErrorKind.CONNECT.value] = 1
    r.stats.last_error = "connect to 127.0.0.1:1: Connection refused"
    text = render_text(r)
    assert "  errors 3  lost 0" in text
    assert "    by kind  connect 1  timeout 2" in text
    assert "    last     connect to 127.0.0.1:1: Connection refused" in text


def test_text_chart_adds_sparkline_and_distribution() -> None:
    text = render_text(make_result(), chart=True)
    assert "  req/s      ▃▆█  min 100  max 300" in text
    assert "latency distribution" in text
    assert "█" in text
    plain = render_text(make_result(), chart=True, ascii_only=True)
    assert "█" not in plain
    assert "▃" not in plain


def test_text_of_several_runs_is_separated() -> None:
    out = render([make_result(), make_result()], "text")
    assert out.count("RESULT ") == 2
    assert "\n\n" in out


def test_json_single_run_is_a_run_object() -> None:
    doc = json.loads(render([make_result()], "json"))
    assert doc["name"] == "r1"
    assert doc["metrics"]["reqs"] == 600
    assert len(doc["stats"]["series"]) == 3
    assert load_runs(doc)[0].stats.requests == 600


def test_json_report_carries_extra_fields() -> None:
    doc = json.loads(render_json([make_result()], {"scenario": "x"}))
    assert doc["scenario"] == "x"
    assert len(load_runs(doc)) == 1


def test_unknown_format() -> None:
    with pytest.raises(ValueError, match="unknown format"):
        render([make_result()], "yaml")  # type: ignore[arg-type]


def test_csv_has_a_header_and_one_row_per_run() -> None:
    r = make_result(proto="http", conns=4)
    r.stats.errors["closed"] = 2
    rows = list(csv.DictReader(io.StringIO(render([r, make_result()], "csv"))))
    assert len(rows) == 2
    assert list(rows[0]) == list(CSV_COLUMNS)
    row = rows[0]
    assert row["name"] == "r1"
    assert row["proto"] == "http"
    assert row["conns"] == "4"
    assert row["reqs"] == "600"
    assert float(row["rps"]) == 200
    assert row["errors"] == "2"
    assert row["closed"] == "2"
    assert row["timeout"] == "0"
    assert float(row["p99_us"]) >= float(row["p50_us"])


def test_markdown_matches_bench_sh_columns() -> None:
    r = make_result(conns=64, depth=16)
    r.name = ""
    lines = render([r], "markdown").splitlines()
    assert lines[0] == (
        "| proto | conns | size | depth | req/s | MB/s | p50 µs | p99 µs "
        "| p99.9 µs | errors |"
    )
    assert lines[1] == "|---|---|---|---|---|---|---|---|---|---|"
    assert lines[2].startswith("| tcp | 64 | 64 | 16 | 200 | 0.0 | ")
    assert "per second" in "\n".join(lines)  # a single run gets its series


def test_markdown_adds_run_and_rate_columns_when_used() -> None:
    a = make_result(rate=1500)
    b = make_result()
    b.name = "closed"
    out = render([a, b], "markdown")
    header, _, row_a, row_b = out.splitlines()
    assert header.startswith("| run | proto | conns | size | depth | rate | req/s ")
    assert row_a.startswith("| r1 | tcp | 32 | 64 | 1 | 1500 | ")
    assert "| closed | tcp | 32 | 64 | 1 | closed | " in row_b
    assert "per second" not in out


def test_markdown_numbers_use_readme_style() -> None:
    r = make_result(seconds=1)
    r.stats.requests = 1_234_567
    r.stats.elapsed_s = 1.0
    row = render_markdown([r]).splitlines()[2]
    assert "| 1,234,567 |" in row


def test_markdown_series_table() -> None:
    out = render_markdown([make_result()], series=True)
    assert "**r1**, per second:" in out
    assert "| second | req/s | MB/s | p50 µs | p99 µs | errors |" in out
    assert "| 2 | 300 | " in out


def test_text_reports_reconnects_only_when_there_were_any() -> None:
    r = make_result(conns=4)
    r.stats.connects = 4
    assert "reconnects" not in render_text(r)
    r.stats.connects = 10
    assert "  reconnects 6" in render_text(r)


def test_text_open_loop_summary_warns_when_behind() -> None:
    r = make_result(rate=400)
    text = render_text(r)
    assert "  open loop  offered 400 req/s, achieved 200 req/s, unsent 0" in text
    assert "fell behind" not in text
    r.stats.unsent = 50
    assert "fell behind" in render_text(r)
    assert "open loop" not in render_text(make_result())


def test_progress_line() -> None:
    summary = make_result().stats.series.summary(2)
    line = progress_line(summary, "w1")
    assert line.startswith("[w1] 3s  300 req/s  p50 ")
    assert line.endswith("errors 0")
    assert progress_line(summary).startswith("3s  ")


def test_series_csv_has_a_row_per_second_and_run() -> None:
    a, b = make_result(seconds=3), make_result(seconds=2)
    b.name = "second"
    rows = list(csv.DictReader(io.StringIO(render_series_csv([a, b]))))
    assert list(rows[0]) == list(SERIES_COLUMNS)
    assert [(r["run"], r["second"], r["rps"]) for r in rows] == [
        ("r1", "0", "100"),
        ("r1", "1", "200"),
        ("r1", "2", "300"),
        ("second", "0", "100"),
        ("second", "1", "200"),
    ]
    assert float(rows[0]["p99_us"]) >= float(rows[0]["p50_us"])


def test_json_carries_per_second_summaries() -> None:
    doc = json.loads(render([make_result()], "json"))
    assert [s["rps"] for s in doc["series"]] == [100, 200, 300]
    assert set(doc["series"][0]) == {
        "second",
        "rps",
        "p50_us",
        "p99_us",
        "errors",
        "mbps",
        "lost",
    }


def test_progress_line_shows_losses() -> None:
    summary = SlotSummary(0, 10.0, 1.0, 2.0, 0, 0.1, lost=3)
    assert progress_line(summary).endswith("errors 0  lost 3")
