# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import itertools

import pytest

from shardnet.mq.assignors import (
    ASSIGNORS,
    RangeAssignor,
    RoundRobinAssignor,
    decode_assignment,
    decode_subscription,
    encode_assignment,
    encode_subscription,
)


def test_subscription_round_trip() -> None:
    data = encode_subscription(["b", "a", "b"])
    assert decode_subscription(data) == ["a", "b"]
    assert decode_subscription(b"\x00garbage") == []


def test_assignment_round_trip() -> None:
    data = encode_assignment({"t": [2, 0], "u": [], "s": [1]})
    assert decode_assignment(data) == {"s": [1], "t": [0, 2]}
    assert decode_assignment(b"") == {}


def test_range_splits_contiguously_with_extras_first() -> None:
    plan = RangeAssignor().assign({"m2": ["t"], "m1": ["t"], "m3": ["t"]}, {"t": 8})
    assert plan == {"m1": {"t": [0, 1, 2]}, "m2": {"t": [3, 4, 5]}, "m3": {"t": [6, 7]}}


def test_range_lines_up_co_partitioned_topics() -> None:
    plan = RangeAssignor().assign({"a": ["x", "y"], "b": ["x", "y"]}, {"x": 4, "y": 4})
    assert plan["a"] == {"x": [0, 1], "y": [0, 1]}
    assert plan["b"] == {"x": [2, 3], "y": [2, 3]}


def test_range_with_more_members_than_partitions() -> None:
    plan = RangeAssignor().assign({"a": ["t"], "b": ["t"], "c": ["t"]}, {"t": 2})
    assert plan == {"a": {"t": [0]}, "b": {"t": [1]}, "c": {}}


def test_roundrobin_balances_across_topics() -> None:
    plan = RoundRobinAssignor().assign(
        {"a": ["x", "y"], "b": ["x", "y"]}, {"x": 3, "y": 3}
    )
    assert plan == {"a": {"x": [0, 2], "y": [1]}, "b": {"x": [1], "y": [0, 2]}}


def test_roundrobin_respects_subscriptions() -> None:
    plan = RoundRobinAssignor().assign({"a": ["x"], "b": ["x", "y"]}, {"x": 2, "y": 2})
    assert plan == {"a": {"x": [0]}, "b": {"x": [1], "y": [0, 1]}}


def test_unknown_topics_are_skipped() -> None:
    for assignor in ASSIGNORS.values():
        assert assignor.assign({"a": ["ghost"]}, {}) == {"a": {}}
    assert RoundRobinAssignor().assign({}, {"t": 3}) == {}


@pytest.mark.parametrize("name", sorted(ASSIGNORS))
@pytest.mark.parametrize(("members", "partitions"), [(1, 5), (2, 5), (3, 7), (5, 3)])
def test_every_partition_owned_exactly_once(
    name: str, members: int, partitions: int
) -> None:
    subs = {f"m{i}": ["x", "y"] for i in range(members)}
    plan = ASSIGNORS[name].assign(subs, {"x": partitions, "y": partitions})
    owned = [
        (t, p)
        for per_member in plan.values()
        for t, ps in per_member.items()
        for p in ps
    ]
    assert sorted(owned) == sorted(itertools.product("xy", range(partitions)))
    totals = [sum(len(ps) for ps in pm.values()) for pm in plan.values()]
    assert max(totals) - min(totals) <= (2 if name == "range" else 1)


@pytest.mark.parametrize("name", sorted(ASSIGNORS))
def test_deterministic_regardless_of_member_order(name: str) -> None:
    subs = {"c": ["t"], "a": ["t"], "b": ["t"]}
    reordered = {"a": ["t"], "b": ["t"], "c": ["t"]}
    assignor = ASSIGNORS[name]
    assert assignor.assign(subs, {"t": 7}) == assignor.assign(reordered, {"t": 7})
