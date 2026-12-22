# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json

import pytest

from shardnet.bench.series import Slot, TimeSeries

S = 1_000_000_000


def test_records_land_in_their_second() -> None:
    ts = TimeSeries()
    ts.record(0, 1_000, 64)
    ts.record(S - 1, 2_000, 64)
    ts.record(S, 3_000, 64)
    ts.record(3 * S + 5, 4_000)
    assert len(ts) == 4
    assert [s.requests for s in ts] == [2, 1, 0, 1]
    assert ts[0].bytes == 128
    assert ts[0].hist.max == 2_000


def test_negative_offsets_go_to_first_slot() -> None:
    ts = TimeSeries()
    ts.record(-5, 10)
    assert ts[0].requests == 1


def test_slot_index_is_clamped_to_max_slots() -> None:
    ts = TimeSeries(max_slots=3)
    ts.record(100 * S, 10)
    assert len(ts) == 3
    assert ts[2].requests == 1


def test_max_slots_must_be_positive() -> None:
    with pytest.raises(ValueError, match="max_slots"):
        TimeSeries(max_slots=0)


def test_errors_and_bytes_are_counted_per_slot() -> None:
    ts = TimeSeries()
    ts.record_error(S + 1)
    ts.record_error(S + 2)
    ts.record_bytes(0, 10)
    assert ts[0].bytes == 10
    assert ts[1].errors == 2


def test_merge_is_slotwise() -> None:
    a, b = TimeSeries(), TimeSeries()
    a.record(0, 1_000)
    b.record(0, 9_000)
    b.record(2 * S, 5_000)
    b.record_error(2 * S)
    a.merge(b)
    assert [s.requests for s in a] == [2, 0, 1]
    assert a[0].hist.min == 1_000
    assert a[0].hist.max == 9_000
    assert a[2].errors == 1


def test_truncate_drops_trailing_slots() -> None:
    ts = TimeSeries()
    for i in range(5):
        ts.record(i * S, 1)
    ts.truncate(3)
    assert len(ts) == 3
    ts.truncate(-1)
    assert len(ts) == 0


def test_summaries_report_microseconds() -> None:
    ts = TimeSeries()
    for v in range(1, 101):
        ts.record(0, v * 1_000, 1_000)
    ts.record_error(0)
    (summary,) = ts.summaries()
    assert summary.second == 0
    assert summary.rps == 100
    assert summary.errors == 1
    assert summary.mbps == pytest.approx(0.1)
    assert 48 <= summary.p50_us <= 52
    assert 97 <= summary.p99_us <= 101


def test_round_trip_through_json() -> None:
    ts = TimeSeries()
    ts.record(0, 1_234, 8)
    ts.record(S, 99_999)
    ts.record_error(S)
    back = TimeSeries.from_dict(json.loads(json.dumps(ts.to_dict())))
    assert len(back) == 2
    for x, y in zip(ts, back, strict=True):
        assert x == y


def test_from_dict_rejects_non_lists() -> None:
    with pytest.raises(ValueError, match="list"):
        TimeSeries.from_dict({"requests": 1})  # type: ignore[arg-type]


def test_from_dict_respects_max_slots() -> None:
    data = [Slot(requests=i).to_dict() for i in range(10)]
    assert len(TimeSeries.from_dict(data, max_slots=4)) == 4


def test_summary_of_a_missing_second_is_zero() -> None:
    ts = TimeSeries()
    ts.record(0, 1_000)
    assert ts.summary(0).rps == 1
    empty = ts.summary(5)
    assert (empty.second, empty.rps, empty.p99_us, empty.errors) == (5, 0, 0, 0)


def test_losses_are_counted_per_second_and_merge() -> None:
    a, b = TimeSeries(), TimeSeries()
    a.record_lost(S + 1, 2)
    b.record_lost(S, 1)
    a.merge(b)
    assert a[1].lost == 3
    assert a.summary(1).lost == 3
    assert TimeSeries.from_dict(a.to_dict())[1].lost == 3
