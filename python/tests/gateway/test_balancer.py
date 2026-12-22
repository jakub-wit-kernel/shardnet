# SPDX-License-Identifier: Apache-2.0
"""Load-balancing policies and their distributions."""

from __future__ import annotations

from collections import Counter

import pytest

from shardnet.gateway.balancer import Balancer, RoundRobin, SmoothWeighted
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
