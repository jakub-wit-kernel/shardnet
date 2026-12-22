# SPDX-License-Identifier: Apache-2.0
"""``Stats`` and ``WorkerReport``: fields, sums and the wire form."""

from __future__ import annotations

import pytest

from shardnet.common.histogram import Histogram
from shardnet.runtime.stats import Stats, WorkerReport, aggregate


def test_fields_match_the_c_sn_stats_struct() -> None:
    assert Stats.field_names() == (
        "accepted",
        "rejected",
        "closed",
        "active",
        "timeouts",
        "bytes_in",
        "bytes_out",
        "read_pauses",
        "pending_out",
        "udp_in",
        "udp_out",
        "udp_dropped",
    )


def test_aggregate_sums_every_field() -> None:
    a = Stats(accepted=3, active=1, bytes_in=100, udp_dropped=2)
    b = Stats(accepted=4, active=2, bytes_out=50, udp_dropped=1)
    total = aggregate([a, b])
    assert total == Stats(
        accepted=7, active=3, bytes_in=100, bytes_out=50, udp_dropped=3
    )
    assert a + b == total
    assert a == Stats(accepted=3, active=1, bytes_in=100, udp_dropped=2)


def test_aggregate_of_nothing_is_zero() -> None:
    assert aggregate([]) == Stats()


def test_counters_only_drops_gauges() -> None:
    s = Stats(accepted=5, closed=2, active=3, pending_out=4096)
    c = s.counters_only()
    assert c.active == 0
    assert c.pending_out == 0
    assert c.accepted == 5
    assert c.closed == 2
    assert s.active == 3


def test_round_trip_through_dict() -> None:
    s = Stats(*range(1, 13))
    assert Stats.from_dict(s.to_dict()) == s


def test_from_dict_ignores_unknown_keys_and_defaults_missing() -> None:
    assert Stats.from_dict({"accepted": 2, "future_field": 9}) == Stats(accepted=2)


@pytest.mark.parametrize("bad", [-1, "3", 1.5, True, None])
def test_from_dict_rejects_bad_values(bad: object) -> None:
    with pytest.raises(ValueError, match="accepted"):
        Stats.from_dict({"accepted": bad})


def test_format_matches_snserver_line() -> None:
    s = Stats(
        accepted=1,
        rejected=2,
        active=3,
        timeouts=4,
        bytes_in=5,
        bytes_out=6,
        pending_out=7,
        read_pauses=8,
        udp_in=9,
        udp_out=10,
        udp_dropped=11,
    )
    assert s.format() == (
        "active=3 accepted=1 rejected=2 timeouts=4 in=5 out=6 pending_out=7 "
        "pauses=8 udp_in=9 udp_out=10 udp_dropped=11"
    )


# ---- worker reports ---------------------------------------------------------


def test_report_round_trip() -> None:
    report = WorkerReport(Stats(accepted=2, closed=2), Histogram([150, 4000]))
    back = WorkerReport.from_dict(report.to_dict())
    assert back == report


def test_report_without_lifetimes_is_accepted() -> None:
    report = WorkerReport.from_dict({"stats": {"closed": 1}})
    assert report.stats.closed == 1
    assert report.lifetimes.total == 0


@pytest.mark.parametrize(
    ("data", "match"),
    [
        ({}, "needs a stats object"),
        ({"stats": 5}, "needs a stats object"),
        ({"stats": {}, "lifetimes": []}, "must be an object"),
        ({"stats": {}, "lifetimes": {"total": 1, "counts": {"0": "x"}}}, "bad"),
        ({"stats": {}, "lifetimes": {"total": 2, "counts": {"0": 1}}}, "bad"),
        ({"stats": {}, "lifetimes": {"total": 1, "counts": {"99999": 1}}}, "bad"),
    ],
)
def test_bad_reports_raise_value_error(data: dict[str, object], match: str) -> None:
    with pytest.raises(ValueError, match=match):
        WorkerReport.from_dict(data)


def test_retire_keeps_counters_and_lifetimes() -> None:
    report = WorkerReport(Stats(accepted=3, active=2), Histogram([7]))
    retired = report.retire()
    assert retired.stats == Stats(accepted=3)
    assert retired.lifetimes.total == 1
    report.lifetimes.record(9)
    assert retired.lifetimes.total == 1


def test_reports_add_up() -> None:
    a = WorkerReport(Stats(closed=1), Histogram([10]))
    b = WorkerReport(Stats(closed=2), Histogram([20, 30]))
    total = a + b
    assert total.stats.closed == 3
    assert total.lifetimes.total == 3
    assert a.lifetimes.total == 1
