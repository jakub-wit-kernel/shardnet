# SPDX-License-Identifier: Apache-2.0
"""Partition assignment strategies and the consumer protocol payloads.

The group leader computes the assignment on the client side: it gets
every member's subscription from JoinGroup, looks up partition counts,
runs the assignor the coordinator selected, and sends the result back
through SyncGroup. The broker only stores and forwards the opaque bytes,
so new strategies need no broker change.

Assignors are deterministic: members and partitions are sorted first,
so every leader computes the same assignment from the same input.

- ``range``: per topic, contiguous ranges of partitions; the first
  ``partitions % members`` members get one extra. Co-partitioned topics
  line up (member i gets partition p of every topic), at the cost of
  imbalance when many topics have few partitions.
- ``roundrobin``: all subscribed partitions dealt one at a time to the
  members subscribed to their topic, which balances totals across topics.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

from .schema import BYTES, INT16, INT32, STRING, Struct, field
from .wire import DecodeError

__all__ = [
    "ASSIGNORS",
    "PROTOCOL_TYPE",
    "Assignment",
    "Assignor",
    "RangeAssignor",
    "RoundRobinAssignor",
    "Subscription",
    "decode_assignment",
    "decode_subscription",
    "encode_assignment",
    "encode_subscription",
]

PROTOCOL_TYPE = "consumer"
_VERSION = 0

Plan = dict[str, dict[str, list[int]]]


@dataclass
class Subscription(Struct):
    """JoinGroup metadata of a consumer: the topics it wants."""

    version: int = field(INT16)
    topics: Sequence[str] = field(STRING, array=True)
    user_data: bytes = field(BYTES, default=b"")


@dataclass
class TopicPartitions(Struct):
    topic: str = field(STRING)
    partitions: Sequence[int] = field(INT32, array=True)


@dataclass
class Assignment(Struct):
    """SyncGroup payload: the partitions a member owns this generation."""

    version: int = field(INT16)
    topics: Sequence[TopicPartitions] = field(TopicPartitions, array=True)
    user_data: bytes = field(BYTES, default=b"")


def encode_subscription(topics: Sequence[str]) -> bytes:
    return Subscription(_VERSION, sorted(set(topics))).to_bytes()


def decode_subscription(data: bytes) -> list[str]:
    """Topics of a subscription; malformed metadata means no topics."""
    try:
        return list(Subscription.from_bytes(data).topics)
    except DecodeError:
        return []


def encode_assignment(owned: Mapping[str, Sequence[int]]) -> bytes:
    return Assignment(
        _VERSION,
        [TopicPartitions(t, sorted(ps)) for t, ps in sorted(owned.items()) if ps],
    ).to_bytes()


def decode_assignment(data: bytes) -> dict[str, list[int]]:
    if not data:
        return {}
    return {t.topic: list(t.partitions) for t in Assignment.from_bytes(data).topics}


class Assignor(Protocol):
    name: str

    def assign(
        self, subscriptions: Mapping[str, Sequence[str]], partitions: Mapping[str, int]
    ) -> Plan:
        """Map member id -> topic -> partitions.

        ``subscriptions`` maps member ids to topics; ``partitions`` gives
        each known topic's partition count (unknown topics are skipped).
        """
        ...


def _empty_plan(subscriptions: Mapping[str, Sequence[str]]) -> Plan:
    return {member: {} for member in subscriptions}


class RangeAssignor:
    name = "range"

    def assign(
        self, subscriptions: Mapping[str, Sequence[str]], partitions: Mapping[str, int]
    ) -> Plan:
        plan = _empty_plan(subscriptions)
        topics = sorted({t for ts in subscriptions.values() for t in ts})
        for topic in topics:
            count = partitions.get(topic, 0)
            members = sorted(m for m, ts in subscriptions.items() if topic in ts)
            if not count or not members:
                continue
            base, extra = divmod(count, len(members))
            start = 0
            for i, member in enumerate(members):
                size = base + (1 if i < extra else 0)
                if size:
                    plan[member][topic] = list(range(start, start + size))
                start += size
        return plan


class RoundRobinAssignor:
    name = "roundrobin"

    def assign(
        self, subscriptions: Mapping[str, Sequence[str]], partitions: Mapping[str, int]
    ) -> Plan:
        plan = _empty_plan(subscriptions)
        members = sorted(subscriptions)
        if not members:
            return plan
        topics = sorted({t for ts in subscriptions.values() for t in ts})
        turn = 0
        for topic in topics:
            for partition in range(partitions.get(topic, 0)):
                # Skip members not subscribed to this topic; at least one is.
                for _ in range(len(members)):
                    member = members[turn % len(members)]
                    turn += 1
                    if topic in subscriptions[member]:
                        plan[member].setdefault(topic, []).append(partition)
                        break
        return plan


ASSIGNORS: dict[str, Assignor] = {
    a.name: a for a in (RangeAssignor(), RoundRobinAssignor())
}
