# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import math

import pytest

from shardnet.runtime.metrics import (
    CONTENT_TYPE,
    Counter,
    Gauge,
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
