# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.transport import Server
from shardnet.dns.upstream import INITIAL_RTT, MAX_RTT, Upstream, UpstreamPool

A = Server("192.0.2.1")
B = Server("192.0.2.2")
C = Server("192.0.2.3")


def servers(pool: UpstreamPool) -> list[Server]:
    return [u.server for u in pool.order()]


def test_ties_keep_the_configured_order() -> None:
    assert servers(UpstreamPool([A, B, C])) == [A, B, C]


def test_faster_upstream_moves_first() -> None:
    pool = UpstreamPool([A, B])
    pool.upstreams[0].record_success(0.2)
    pool.upstreams[1].record_success(0.001)
    assert servers(pool) == [B, A]


def test_failure_sends_an_upstream_to_the_back() -> None:
    pool = UpstreamPool([A, B, C])
    pool.upstreams[0].record_failure(2.0)
    assert servers(pool) == [B, C, A]
    assert pool.upstreams[0].failures == 1


def test_smoothing() -> None:
    up = Upstream(A)
    up.record_success(INITIAL_RTT + 1.0)
    assert up.srtt == pytest.approx(INITIAL_RTT + 0.3)
    assert up.successes == 1


def test_failures_double_up_to_a_cap() -> None:
    up = Upstream(A, srtt=1.0)
    up.record_failure(0.1)
    assert up.srtt == 2.0
    for _ in range(10):
        up.record_failure(0.1)
    assert up.srtt == MAX_RTT


def test_a_failed_upstream_is_eventually_retried() -> None:
    pool = UpstreamPool([A, B])
    pool.upstreams[0].record_failure(2.0)
    rounds = 0
    while servers(pool)[0] != A:
        pool.upstreams[1].record_success(0.05)
        rounds += 1
        assert rounds < 500
    assert rounds > 10


def test_empty_pool() -> None:
    with pytest.raises(ValueError, match="at least one"):
        UpstreamPool([])
