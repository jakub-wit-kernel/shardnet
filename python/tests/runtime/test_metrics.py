# SPDX-License-Identifier: Apache-2.0
"""Counters, gauges, histograms and the 0.0.4 text format."""

from __future__ import annotations

import math

import pytest

from shardnet.runtime.metrics import (
    CONTENT_TYPE,
    Counter,
    Gauge,
    Histogram,
    MetricFamily,
    Registry,
    Sample,
    render,
)


def test_counter_counts_up_only() -> None:
    c = Counter("requests_total", "Requests.")
    c.inc()
    c.inc(2.5)
    assert c.value == 3.5
    with pytest.raises(ValueError, match="only go up"):
        c.inc(-1)


def test_gauge_moves_both_ways() -> None:
    g = Gauge("temperature", "Degrees.")
    g.set(10)
    g.inc(5)
    g.dec(2)
    assert g.value == 13


def test_labelled_series_are_independent() -> None:
    c = Counter("hits_total", "Hits.", ["worker", "kind"])
    c.labels("0", "tcp").inc()
    c.labels(worker=0, kind="tcp").inc()
    c.labels("1", "udp").inc(5)
    assert c.labels("0", "tcp").value == 2
    assert c.labels(worker="1", kind="udp").value == 5


def test_label_misuse_is_reported() -> None:
    c = Counter("hits_total", "Hits.", ["worker"])
    with pytest.raises(ValueError, match="takes 1 label values"):
        c.labels("0", "extra")
    with pytest.raises(ValueError, match="takes labels"):
        c.labels(shard="0")
    with pytest.raises(TypeError):
        c.labels("0", worker="0")
    with pytest.raises(ValueError, match=r"use \.labels"):
        c.inc()


@pytest.mark.parametrize("name", ["", "1abc", "has space", "dash-ed", "é"])
def test_invalid_metric_names(name: str) -> None:
    with pytest.raises(ValueError, match="invalid metric name"):
        Counter(name, "x")


@pytest.mark.parametrize("label", ["", "__reserved", "a:b", "9x"])
def test_invalid_label_names(label: str) -> None:
    with pytest.raises(ValueError, match="invalid label name"):
        Gauge("g", "x", [label])


def test_duplicate_label_names() -> None:
    with pytest.raises(ValueError, match="duplicate"):
        Gauge("g", "x", ["a", "a"])


def test_series_count_is_capped() -> None:
    c = Counter("by_peer_total", "x", ["peer"], max_series=3)
    for peer in "abc":
        c.labels(peer).inc()
    with pytest.raises(ValueError, match="more than 3 series"):
        c.labels("d")
    c.remove("a")
    c.labels("d").inc()


def test_registry_rejects_duplicates() -> None:
    reg = Registry()
    Counter("a_total", "x", registry=reg)
    with pytest.raises(ValueError, match="already registered"):
        Gauge("a_total", "y", registry=reg)
    reg.unregister("a_total")
    Gauge("a_total", "y", registry=reg)
    assert reg.get("a_total") is not None


def test_exposition_format() -> None:
    reg = Registry()
    c = Counter("http_requests_total", "Requests served.", ["code"], registry=reg)
    g = Gauge("queue_depth", "Items waiting.", registry=reg)
    c.labels("200").inc(3)
    c.labels("500").inc()
    g.set(1.5)
    assert reg.render() == (
        "# HELP http_requests_total Requests served.\n"
        "# TYPE http_requests_total counter\n"
        'http_requests_total{code="200"} 3\n'
        'http_requests_total{code="500"} 1\n'
        "# HELP queue_depth Items waiting.\n"
        "# TYPE queue_depth gauge\n"
        "queue_depth 1.5\n"
    )
    assert "version=0.0.4" in CONTENT_TYPE


def test_escaping() -> None:
    reg = Registry()
    c = Counter("odd_total", 'Help with \\ and\nnewline "quotes".', ["v"], registry=reg)
    c.labels('a"b\\c\nd').inc()
    text = reg.render()
    assert '# HELP odd_total Help with \\\\ and\\nnewline "quotes".\n' in text
    assert 'odd_total{v="a\\"b\\\\c\\nd"} 1\n' in text


def test_special_values() -> None:
    fam = MetricFamily(
        "g",
        "gauge",
        "",
        [
            Sample("g", (("k", "nan"),), math.nan),
            Sample("g", (("k", "inf"),), math.inf),
            Sample("g", (("k", "ninf"),), -math.inf),
            Sample("g", (("k", "big"),), 1e20),
            Sample("g", (("k", "neg"),), -2.0),
        ],
    )
    assert render([fam]) == (
        "# TYPE g gauge\n"
        'g{k="nan"} NaN\n'
        'g{k="inf"} +Inf\n'
        'g{k="ninf"} -Inf\n'
        'g{k="big"} 1e+20\n'
        'g{k="neg"} -2\n'
    )


def test_collectors_add_families_at_scrape_time() -> None:
    reg = Registry()
    calls = []

    def collector() -> list[MetricFamily]:
        calls.append(1)
        return [
            MetricFamily(
                "live_value",
                "gauge",
                "Computed.",
                [Sample("live_value", (), len(calls))],
            )
        ]

    reg.add_collector(collector)
    assert "live_value 1\n" in reg.render()
    assert "live_value 2\n" in reg.render()
    reg.remove_collector(collector)
    assert reg.render() == ""


def test_family_names_must_be_unique_across_collectors() -> None:
    reg = Registry()
    Gauge("dup", "x", registry=reg)
    reg.add_collector(lambda: [MetricFamily("dup", "gauge", "", [])])
    with pytest.raises(ValueError, match="reported twice"):
        reg.render()


def test_unknown_kind_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown metric type"):
        render([MetricFamily("x", "meter", "", [])])


# ---- histograms -------------------------------------------------------------


def test_histogram_exposition_with_exact_small_values() -> None:
    reg = Registry()
    h = Histogram(
        "batch_size", "Items per batch.", buckets=[1, 5, 10], unit=1, registry=reg
    )
    for v in (0, 1, 2, 5, 7, 30):
        h.observe(v)
    assert reg.render() == (
        "# HELP batch_size Items per batch.\n"
        "# TYPE batch_size histogram\n"
        'batch_size_bucket{le="1"} 2\n'
        'batch_size_bucket{le="5"} 4\n'
        'batch_size_bucket{le="10"} 5\n'
        'batch_size_bucket{le="+Inf"} 6\n'
        "batch_size_sum 45\n"
        "batch_size_count 6\n"
    )


def test_histogram_labels_put_le_last() -> None:
    reg = Registry()
    h = Histogram("lat_seconds", "x", ["worker"], buckets=[0.1], registry=reg)
    h.labels("3").observe(0.05)
    text = reg.render()
    assert 'lat_seconds_bucket{worker="3",le="0.1"} 1\n' in text
    assert 'lat_seconds_bucket{worker="3",le="+Inf"} 1\n' in text
    assert 'lat_seconds_count{worker="3"} 1\n' in text


def test_histogram_in_seconds_with_microsecond_resolution() -> None:
    h = Histogram("lat_seconds", "x")
    for ms in range(1, 101):
        h.observe(ms / 1000)
    child = h.labels()
    assert child.count == 100
    assert child.sum == pytest.approx(5.05, rel=1e-6)
    assert child.percentile(50) == pytest.approx(0.050, rel=0.04)
    assert child.percentile(99) == pytest.approx(0.099, rel=0.04)
    counts = dict(zip(h.buckets, child.cumulative(h.buckets), strict=True))
    assert counts[0.001] == 1
    assert counts[0.01] == pytest.approx(10, abs=1)
    assert counts[0.1] == 100
    assert counts[10.0] == 100


def test_cumulative_counts_never_decrease() -> None:
    h = Histogram("x_seconds", "x")
    for i in range(1, 2000):
        h.observe(i * 0.00731)
    counts = h.labels().cumulative(h.buckets)
    assert counts == sorted(counts)
    assert counts[-1] <= 1999


def test_histograms_from_workers_merge_exactly() -> None:
    from shardnet.common.histogram import Histogram as LogLinear

    total = Histogram("lat_seconds", "x")
    parts = [LogLinear([100, 200]), LogLinear([300])]
    for part in parts:
        total.merge(LogLinear.from_dict(part.to_dict()))
    child = total.labels()
    assert child.count == 3
    assert child.sum == pytest.approx(600e-6)


def test_time_observes_elapsed_seconds() -> None:
    h = Histogram("op_seconds", "x")
    with h.time():
        pass
    assert h.labels().count == 1
    assert 0 <= h.labels().sum < 1


@pytest.mark.parametrize("value", [-1.0, math.nan, math.inf])
def test_histogram_rejects_bad_observations(value: float) -> None:
    with pytest.raises(ValueError, match="cannot observe"):
        Histogram("h", "x").observe(value)


@pytest.mark.parametrize(
    ("buckets", "match"),
    [
        ([], "non-empty"),
        ([1, math.inf], "finite"),
        ([2, 1], "increase"),
        ([1, 1], "increase"),
    ],
)
def test_histogram_bucket_validation(buckets: list[float], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        Histogram("h", "x", buckets=buckets)


def test_histogram_reserves_le() -> None:
    with pytest.raises(ValueError, match="reserved"):
        Histogram("h", "x", ["le"])
    with pytest.raises(ValueError, match="unit"):
        Histogram("h", "x", unit=0)
