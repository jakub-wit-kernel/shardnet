# SPDX-License-Identifier: Apache-2.0
"""Consistent hashing: ring balance, stability under change, hash keys."""

from __future__ import annotations

from collections import Counter

import pytest

from shardnet.gateway.balancer import ConsistentHash, HashKey, make_balancer
from shardnet.gateway.endpoint import Endpoint
from shardnet.gateway.hashring import HashRing, ring_hash
from shardnet.http.headers import Headers

KEYS = [f"client-{i}" for i in range(10_000)]


def owners(ring: HashRing) -> dict[str, str | None]:
    return {k: ring.lookup(k) for k in KEYS}


def test_ring_hash_is_stable_across_processes() -> None:
    # A fixed value: the ring must not depend on PYTHONHASHSEED.
    assert ring_hash("a") == 0x40F89E395B66422F


def test_ring_size_follows_weights_and_virtual_nodes() -> None:
    ring = HashRing([("a", 1), ("b", 3)], virtual_nodes=10)
    assert len(ring) == 40
    assert ring.nodes == {"a", "b"}


def test_virtual_nodes_spread_keys_evenly() -> None:
    ring = HashRing([(f"n{i}", 1) for i in range(5)], virtual_nodes=200)
    counts = Counter(owners(ring).values())
    for node in ring.nodes:
        assert 1500 < counts[node] < 2500


def test_weights_scale_the_share_of_keys() -> None:
    ring = HashRing([("small", 1), ("big", 3)], virtual_nodes=200)
    counts = Counter(owners(ring).values())
    assert 2.4 < counts["big"] / counts["small"] < 3.8


def test_adding_a_node_moves_only_keys_to_it() -> None:
    nodes = [(f"n{i}", 1) for i in range(10)]
    before = owners(HashRing(nodes))
    after = owners(HashRing([*nodes, ("n10", 1)]))
    moved = [k for k in KEYS if before[k] != after[k]]
    assert all(after[k] == "n10" for k in moved)
    # About 1/11 of the keys should move.
    assert 0.05 < len(moved) / len(KEYS) < 0.14


def test_removing_a_node_moves_only_its_keys() -> None:
    nodes = [(f"n{i}", 1) for i in range(10)]
    before = owners(HashRing(nodes))
    after = owners(HashRing(nodes[1:]))
    for key in KEYS:
        if before[key] != "n0":
            assert after[key] == before[key]
        else:
            assert after[key] != "n0"


def test_lookup_skips_rejected_nodes() -> None:
    ring = HashRing([("a", 1), ("b", 1), ("c", 1)])
    key = next(k for k in KEYS if ring.lookup(k) == "a")
    fallback = ring.lookup(key, lambda n: n != "a")
    assert fallback in {"b", "c"}
    assert ring.lookup(key, lambda n: False) is None
    assert HashRing([]).lookup("x") is None


def test_virtual_nodes_must_be_positive() -> None:
    with pytest.raises(ValueError, match="virtual_nodes"):
        HashRing([("a", 1)], virtual_nodes=0)


def test_balancer_is_sticky_per_key() -> None:
    eps = [Endpoint(f"10.0.0.{i}", 80) for i in range(4)]
    ch = ConsistentHash(eps)
    for key in KEYS[:200]:
        first = ch.pick(eps, 0.0, key)
        assert all(ch.pick(eps, 0.0, key) is first for _ in range(3))


def test_unavailable_owner_sheds_only_its_keys_and_gets_them_back() -> None:
    eps = [Endpoint(f"10.0.0.{i}", 80) for i in range(4)]
    ch = ConsistentHash(eps)
    before = {k: ch.pick(eps, 0.0, k) for k in KEYS[:2000]}
    survivors = eps[1:]
    during = {k: ch.pick(survivors, 0.0, k) for k in before}
    for key, ep in before.items():
        if ep is not eps[0]:
            assert during[key] is ep
    after = {k: ch.pick(eps, 0.0, k) for k in before}
    assert after == before


def test_requests_without_a_key_fall_back_to_round_robin() -> None:
    eps = [Endpoint(f"10.0.0.{i}", 80) for i in range(3)]
    ch = ConsistentHash(eps)
    picks = Counter(ch.pick(eps, 0.0, None).key for _ in range(30))
    assert set(picks.values()) == {10}


def test_candidates_outside_the_ring_fall_back() -> None:
    ch = ConsistentHash([Endpoint("a", 1)])
    stranger = Endpoint("b", 1)
    assert ch.pick([stranger], 0.0, "k") is stranger


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("ip", HashKey("ip")),
        ("IP", HashKey("ip")),
        ("header:X-User", HashKey("header", "X-User")),
        ("cookie: session", HashKey("cookie", "session")),
    ],
)
def test_hash_key_parsing(text: str, expected: HashKey) -> None:
    assert HashKey.parse(text) == expected


@pytest.mark.parametrize("text", ["", "header", "header:", "cookie:", "ip:x", "path"])
def test_bad_hash_keys(text: str) -> None:
    with pytest.raises(ValueError, match="invalid hash key"):
        HashKey.parse(text)


def test_hash_key_extraction() -> None:
    headers = Headers([("X-User", "u1")])
    cookies = {"sid": "s1"}
    assert HashKey("ip").extract("1.2.3.4", headers, cookies) == "1.2.3.4"
    assert HashKey("header", "x-user").extract("ip", headers, cookies) == "u1"
    assert HashKey("cookie", "sid").extract("ip", headers, cookies) == "s1"
    assert HashKey("cookie", "other").extract("ip", headers, cookies) is None
    assert str(HashKey("header", "X-User")) == "header:X-User"
    assert str(HashKey("ip")) == "ip"


def test_make_balancer_knows_every_policy() -> None:
    eps = [Endpoint("a", 1)]
    for name in (
        "round_robin",
        "weighted_round_robin",
        "least_connections",
        "random_two_choices",
        "consistent_hash",
    ):
        assert make_balancer(name, eps).name == name
    with pytest.raises(ValueError, match="unknown balancer"):
        make_balancer("fastest", eps)
