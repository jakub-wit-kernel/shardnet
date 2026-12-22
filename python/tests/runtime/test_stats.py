# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.runtime.stats import Stats, aggregate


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
