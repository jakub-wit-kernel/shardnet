# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import math

import pytest

from shardnet.bench.compare import (
    IMPROVED,
    OK,
    REGRESSED,
    UNCHECKED,
    Delta,
    Threshold,
    compare_runs,
    metric_name,
    parse_threshold,
)
from shardnet.bench.result import RunResult
from shardnet.bench.stats import Recorder
from shardnet.bench.workload import Workload
from shardnet.common.errors import ConfigError

S = 1_000_000_000


def run(
    requests: int = 1000, latency_us: int = 100, errors: int = 0, name: str = ""
) -> RunResult:
    rec = Recorder(lambda: 0)
    rec.start_measuring(0)
    for _ in range(requests):
        rec.record(latency_us * 1_000, 0)
    rec.finish(S)
    snap = rec.snapshot()
    snap.errors["timeout"] = errors
    return RunResult(Workload(), snap, name=name)


@pytest.mark.parametrize(
    ("text", "name"),
    [("p99", "p99_us"), ("P99.9", "p999_us"), ("rps", "rps"), (" max ", "max_us")],
)
def test_metric_aliases(text: str, name: str) -> None:
    assert metric_name(text) == name


def test_unknown_metric() -> None:
    with pytest.raises(ConfigError, match="unknown metric"):
        metric_name("latency")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("p99=10%", Threshold("p99_us", 0.10, True)),
        ("rps=-5%", Threshold("rps", 0.05, True)),
        ("rps=5%", Threshold("rps", 0.05, True)),
        ("errors=0", Threshold("errors", 0.0, False)),
        ("p99=200us", Threshold("p99_us", 200.0, False)),
        ("p50=1.5ms", Threshold("p50_us", 1500.0, False)),
        ("mbps=-10", Threshold("mbps", 10.0, False)),
    ],
)
def test_parse_threshold(text: str, expected: Threshold) -> None:
    assert parse_threshold(text) == expected


@pytest.mark.parametrize(
    ("text", "match"),
    [
        ("p99", "METRIC=LIMIT"),
        ("p99=-10%", "positive"),
        ("rps=+5%", "negative"),
        ("p99=ten%", "percentage"),
        ("rps=lots", "bad limit"),
        ("foo=1%", "unknown metric"),
    ],
)
def test_bad_thresholds(text: str, match: str) -> None:
    with pytest.raises(ConfigError, match=match):
        parse_threshold(text)


def test_threshold_descriptions() -> None:
    assert parse_threshold("p99=10%").describe() == "+10%"
    assert parse_threshold("rps=-5%").describe() == "-5%"
    assert parse_threshold("errors=0").describe() == "+0"


@pytest.mark.parametrize(
    ("threshold", "base", "new", "exceeded"),
    [
        ("p99=10%", 100, 110, False),
        ("p99=10%", 100, 111, True),
        ("p99=10%", 100, 50, False),
        ("rps=-5%", 1000, 951, False),
        ("rps=-5%", 1000, 949, True),
        ("rps=-5%", 1000, 2000, False),
        ("errors=0", 0, 0, False),
        ("errors=0", 0, 1, True),
        ("errors=2", 1, 3, False),
        ("p99=10%", 0, 1, True),
        ("p99=200us", 1000, 1150, False),
        ("p99=200us", 1000, 1250, True),
    ],
)
def test_exceeded(threshold: str, base: float, new: float, exceeded: bool) -> None:
    assert parse_threshold(threshold).exceeded(base, new) is exceeded


def test_delta_change() -> None:
    assert Delta("r", "rps", 200, 150, None, OK).change == -0.25
    assert Delta("r", "errors", 0, 0, None, OK).change == 0
    assert Delta("r", "errors", 0, 3, None, OK).change == math.inf


def test_single_runs_are_compared_whatever_their_labels() -> None:
    cmp = compare_runs(
        [run(name="a")],
        [run(requests=900, latency_us=130, name="b")],
        [parse_threshold("p99=10%"), parse_threshold("rps=-5%")],
    )
    by_metric = {d.metric: d for d in cmp.deltas}
    assert by_metric["rps"].status == REGRESSED
    assert by_metric["p99_us"].status == REGRESSED
    assert by_metric["p50_us"].status == UNCHECKED
    assert cmp.regressed
    assert {d.metric for d in cmp.regressions} == {"rps", "p99_us"}


def test_improvements_are_marked() -> None:
    cmp = compare_runs([run()], [run(latency_us=50)], [parse_threshold("p99=10%")])
    assert next(d for d in cmp.deltas if d.metric == "p99_us").status == IMPROVED
    assert not cmp.regressed


def test_within_threshold_is_ok() -> None:
    cmp = compare_runs([run()], [run(requests=980)], [parse_threshold("rps=-5%")])
    assert next(d for d in cmp.deltas if d.metric == "rps").status == OK


def test_extra_threshold_metrics_are_shown() -> None:
    cmp = compare_runs([run()], [run()], [parse_threshold("mbps=-1%")])
    assert "mbps" in {d.metric for d in cmp.deltas}


def test_reports_are_matched_by_label() -> None:
    base = [run(name="a"), run(name="b"), run(name="gone")]
    new = [run(name="b", errors=1), run(name="a"), run(name="fresh")]
    cmp = compare_runs(base, new, [parse_threshold("errors=0")])
    assert cmp.missing == ["gone"]
    assert cmp.added == ["fresh"]
    assert [d.run for d in cmp.regressions] == ["b"]
