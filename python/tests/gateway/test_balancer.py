# SPDX-License-Identifier: Apache-2.0
"""Load-balancing policies and their distributions."""

from __future__ import annotations

import random
from collections import Counter

import pytest

from shardnet.gateway.balancer import (
    Balancer,
    LeastConnections,
    PowerOfTwoChoices,
    RoundRobin,
    SmoothWeighted,
)
from shardnet.gateway.endpoint import Endpoint


def endpoints(*weights: int) -> list[Endpoint]:
    return [Endpoint(f"10.0.0.{i}", 80, w) for i, w in enumerate(weights, 1)]


def spread(balancer: Balancer, eps: list[Endpoint], n: int) -> Counter[str]:
    return Counter(balancer.pick(eps, 0.0).key for _ in range(n))


def test_round_robin_cycles_in_order() -> None:
    eps = endpoints(1, 5, 1)
    rr = RoundRobin()
    picks = [rr.pick(eps, 0.0).key for _ in range(6)]
    assert picks == [e.key for e in eps] * 2


def test_round_robin_adapts_to_a_shrinking_candidate_set() -> None:
    eps = endpoints(1, 1, 1)
    rr = RoundRobin()
    rr.pick(eps, 0.0)
    counts = spread(rr, eps[:2], 100)
    assert counts == {eps[0].key: 50, eps[1].key: 50}


def test_smooth_weighted_sequence_is_interleaved() -> None:
    a, b, c = endpoints(5, 1, 1)
    wrr = SmoothWeighted()
    names = {a.key: "a", b.key: "b", c.key: "c"}
    picks = "".join(names[wrr.pick([a, b, c], 0.0).key] for _ in range(7))
    assert picks == "aabacaa"


def test_smooth_weighted_distribution_matches_weights() -> None:
    eps = endpoints(3, 2, 1)
    counts = spread(SmoothWeighted(), eps, 600)
    assert [counts[e.key] for e in eps] == [300, 200, 100]


def test_smooth_weighted_honours_slow_start() -> None:
    warm, cold = (
        Endpoint("a", 1, 10, slow_start=10.0),
        Endpoint("b", 1, 10, slow_start=10.0),
    )
    cold.recover(0.0)
    wrr = SmoothWeighted()
    early = Counter(wrr.pick([warm, cold], 1.0).key for _ in range(110))
    # At t=1 the cold endpoint has weight 1 against 10.
    assert early["b:1"] == 10
    late = Counter(wrr.pick([warm, cold], 20.0).key for _ in range(100))
    assert late["a:1"] == late["b:1"] == 50


def test_smooth_weighted_needs_candidates() -> None:
    with pytest.raises(ValueError, match="at least one"):
        SmoothWeighted().pick([], 0.0)


def test_least_connections_prefers_the_idlest_endpoint() -> None:
    a, b, c = endpoints(1, 1, 1)
    a.inflight, b.inflight, c.inflight = 4, 1, 2
    assert LeastConnections().pick([a, b, c], 0.0) is b


def test_least_connections_weighs_inflight_by_weight() -> None:
    small, big = endpoints(1, 4)
    small.inflight, big.inflight = 1, 3
    # (1+1)/1 = 2 against (3+1)/4 = 1.
    assert LeastConnections().pick([small, big], 0.0) is big


def test_least_connections_rotates_between_ties() -> None:
    eps = endpoints(1, 1, 1)
    counts = spread(LeastConnections(), eps, 300)
    assert set(counts.values()) == {100}


def test_least_connections_balances_concurrent_requests() -> None:
    eps = endpoints(1, 2, 1)
    lc = LeastConnections()
    for _ in range(40):
        lc.pick(eps, 0.0).inflight += 1
    assert [e.inflight for e in eps] == [10, 20, 10]


def test_two_choices_avoids_the_busiest_endpoint() -> None:
    eps = endpoints(1, 1, 1, 1)
    eps[0].inflight = 100
    p2c = PowerOfTwoChoices(random.Random(7))
    counts = spread(p2c, eps, 3000)
    # The busy endpoint only wins when it is drawn against itself, never.
    assert counts[eps[0].key] == 0
    for ep in eps[1:]:
        assert 800 < counts[ep.key] < 1200


def test_two_choices_spreads_concurrent_load_evenly() -> None:
    eps = endpoints(*([1] * 8))
    p2c = PowerOfTwoChoices(random.Random(1))
    for _ in range(800):
        p2c.pick(eps, 0.0).inflight += 1
    loads = [e.inflight for e in eps]
    assert max(loads) - min(loads) <= 2


def test_two_choices_with_one_candidate() -> None:
    (only,) = endpoints(1)
    assert PowerOfTwoChoices().pick([only], 0.0) is only
