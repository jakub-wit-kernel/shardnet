# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import random

import pytest

from shardnet.common.histogram import (
    BUCKETS,
    SUB,
    Histogram,
    bucket_high,
    bucket_index,
    bucket_low,
)


def test_small_values_are_exact() -> None:
    for v in range(SUB):
        assert bucket_index(v) == v
        assert bucket_low(v) == bucket_high(v) == v


@pytest.mark.parametrize("v", [32, 33, 63, 64, 1000, 123_456_789, 2**40 + 7, 2**64 - 1])
def test_buckets_contain_their_values(v: int) -> None:
    idx = bucket_index(v)
    assert bucket_low(idx) <= v <= bucket_high(idx)


def test_buckets_are_contiguous() -> None:
    for idx in range(1, BUCKETS):
        assert bucket_low(idx) == bucket_high(idx - 1) + 1
    assert bucket_high(BUCKETS - 1) == 2**64 - 1


def test_matches_c_layout_spot_checks() -> None:
    # Same numbers as tests/test_hist.c in the C engine.
    assert bucket_index(32) == 32
    assert bucket_index(64) == 64
    assert bucket_low(bucket_index(1_000_000)) <= 1_000_000


def test_rejects_out_of_range() -> None:
    with pytest.raises(ValueError, match="out of range"):
        bucket_index(-1)
    with pytest.raises(ValueError, match="out of range"):
        bucket_index(2**64)
    with pytest.raises(IndexError):
        bucket_low(BUCKETS)


def test_percentile_nearest_rank() -> None:
    h = Histogram([1, 2, 3])
    assert h.percentile(50) == 2
    assert h.percentile(34) == 2
    assert h.percentile(33) == 1
    assert h.percentile(67) == 3
    h = Histogram(range(1, 11))
    assert h.percentile(90) == 9
    assert h.percentile(70) == 7
    assert h.percentile(100) == 10


def test_percentiles_within_relative_error() -> None:
    rng = random.Random(7)
    vals = sorted(int(rng.lognormvariate(10, 2)) + 1 for _ in range(20_000))
    h = Histogram(vals)
    for p in (50, 90, 99, 99.9):
        exact = vals[int(p / 100 * len(vals)) - 1]
        est = h.percentile(p)
        assert abs(est - exact) / exact < 1 / 32 + 1e-9, (p, exact, est)


def test_percentile_validates_range() -> None:
    h = Histogram([1])
    for bad in (0, -1, 100.5):
        with pytest.raises(ValueError, match="percentile"):
            h.percentile(bad)


def test_empty_histogram() -> None:
    h = Histogram()
    assert h.percentile(50) == 0
    assert h.mean() == 0.0
    assert h.stddev() == 0.0
    assert not h
    assert repr(h) == "Histogram(empty)"


def test_merge_equals_combined() -> None:
    rng = random.Random(1)
    a, b, both = Histogram(), Histogram(), Histogram()
    for _ in range(5000):
        v = rng.randrange(10**9)
        (a if rng.random() < 0.5 else b).record(v)
        both.record(v)
    a.merge(b)
    assert a == both
    assert a.percentile(99) == both.percentile(99)


def test_merge_into_empty_keeps_min_max() -> None:
    a = Histogram()
    a.merge(Histogram([5, 9]))
    assert (a.min, a.max, a.total) == (5, 9, 2)


def test_record_with_count() -> None:
    h = Histogram()
    h.record(100, count=3)
    h.record(7, count=0)
    assert h.total == 3
    assert h.sum == 300
    with pytest.raises(ValueError, match="count"):
        h.record(1, count=-1)


def test_mean_and_stddev() -> None:
    h = Histogram([10, 20, 30])
    assert h.mean() == 20
    assert h.stddev() == pytest.approx(10, rel=0.01)


def test_round_trip_dict() -> None:
    h = Histogram([1, 50, 5000, 10**7])
    assert Histogram.from_dict(h.to_dict()) == h


def test_from_dict_rejects_inconsistent_totals() -> None:
    data = Histogram([1, 2]).to_dict()
    data["total"] = 5
    with pytest.raises(ValueError, match="add up"):
        Histogram.from_dict(data)
    with pytest.raises(ValueError, match="bad bucket"):
        Histogram.from_dict({"counts": {str(BUCKETS): 1}, "total": 1})


def test_buckets_iterates_in_order() -> None:
    h = Histogram([5000, 1, 1, 70])
    rows = list(h.buckets())
    assert [r[2] for r in rows] == [2, 1, 1]
    assert rows == sorted(rows)


def test_reset_and_repr() -> None:
    h = Histogram([3, 4])
    assert "n=2" in repr(h)
    h.reset()
    assert h == Histogram()


def test_not_hashable() -> None:
    with pytest.raises(TypeError):
        hash(Histogram())


def test_copy_is_independent() -> None:
    h = Histogram([1, 100, 10_000])
    c = h.copy()
    assert c == h
    c.record(5)
    h.record(7, count=2)
    assert c.total == 4
    assert h.total == 5
    assert Histogram().copy() == Histogram()
