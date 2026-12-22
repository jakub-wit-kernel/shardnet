# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json

import pytest

from shardnet.bench.render import render, render_json, render_text
from shardnet.bench.result import RunResult, load_runs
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
