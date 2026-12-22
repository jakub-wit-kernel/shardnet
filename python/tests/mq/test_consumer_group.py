# SPDX-License-Identifier: Apache-2.0
"""Consumers in groups: rebalances, expiry, fencing and committed offsets."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest

from shardnet.mq.broker import Broker
from shardnet.mq.consumer import Consumer, ConsumerRecord, TopicPartition
from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.producer import Producer

from .conftest import StartBroker
from .helpers import wait_for

TOPIC = "events"
PARTITIONS = 6

FAST = {
    "session_timeout_ms": 400,
    "heartbeat_interval_ms": 40,
    "rebalance_timeout_ms": 3000,
    "fetch_max_wait_ms": 50,
    "auto_offset_reset": "earliest",
}


class Runner:
    """Polls one consumer in the background, collecting what it reads."""

    def __init__(self, consumer: Consumer) -> None:
        self.consumer = consumer
        self.records: list[ConsumerRecord] = []
        self.assignments: list[set[TopicPartition]] = []
        self.revocations: list[set[TopicPartition]] = []
        self.task: asyncio.Task[None] | None = None

    def on_assign(self, partitions: set[TopicPartition]) -> None:
        self.assignments.append(partitions)

    async def on_revoke(self, partitions: set[TopicPartition]) -> None:
        self.revocations.append(partitions)

    def start(self, *topics: str) -> Runner:
        self.consumer.subscribe(
            topics or (TOPIC,), on_assign=self.on_assign, on_revoke=self.on_revoke
        )
        self.task = asyncio.create_task(self._loop())
        return self

    async def _loop(self) -> None:
        while True:
            self.records += await self.consumer.poll(timeout_ms=100)

    async def halt(self) -> None:
        """Stop polling without leaving the group (a paused process)."""
        if self.task is not None:
            self.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.task
            self.task = None

    async def stop(self) -> None:
        await self.halt()
        await self.consumer.close()


@pytest.fixture
async def env(broker: Broker) -> AsyncIterator[tuple[Broker, Callable[..., Runner]]]:
    broker.topics.create(TOPIC, PARTITIONS)
    runners: list[Runner] = []

    def make(**overrides: Any) -> Runner:
        settings = {**FAST, **overrides}
        consumer = Consumer(f"127.0.0.1:{broker.port}", group_id="g", **settings)
        runner = Runner(consumer)
        runners.append(runner)
        return runner

    yield broker, make
    for runner in runners:
        await runner.stop()


async def produce(broker: Broker, count: int, start: int = 0) -> None:
    async with Producer(f"127.0.0.1:{broker.port}", linger_ms=2) as producer:
        futures = [
            await producer.send(TOPIC, b"%05d" % i, key=b"k%d" % (i % 13))
            for i in range(start, start + count)
        ]
        await asyncio.gather(*futures)


def owned(*runners: Runner) -> list[set[TopicPartition]]:
    return [r.consumer.assignment() for r in runners]


def balanced(*runners: Runner) -> bool:
    sets = owned(*runners)
    union = set().union(*sets)
    return (
        all(r.consumer.generation == runners[0].consumer.generation for r in runners)
        and sum(len(s) for s in sets) == PARTITIONS
        and len(union) == PARTITIONS
        and max(len(s) for s in sets) - min(len(s) for s in sets) <= 1
    )


def values(*runners: Runner) -> list[bytes]:
    return sorted(r.value or b"" for x in runners for r in x.records)


async def test_single_member_owns_everything(env: tuple[Broker, Any]) -> None:
    broker, make = env
    a = make().start()
    await wait_for(lambda: len(a.consumer.assignment()) == PARTITIONS)
    assert a.assignments == [{(TOPIC, p) for p in range(PARTITIONS)}]
    await produce(broker, 100)
    await wait_for(lambda: len(a.records) == 100)
    for p in range(PARTITIONS):
        offsets = [r.offset for r in a.records if r.partition == p]
        assert offsets == sorted(offsets)


async def test_two_members_split_partitions(env: tuple[Broker, Any]) -> None:
    broker, make = env
    a = make().start()
    await wait_for(lambda: len(a.consumer.assignment()) == PARTITIONS)
    b = make().start()
    await wait_for(lambda: balanced(a, b))
    assert a.revocations  # a gave up its partitions for the rebalance
    assert not a.consumer.assignment() & b.consumer.assignment()
    await produce(broker, 200)
    await wait_for(lambda: len(a.records) + len(b.records) >= 200)
    assert values(a, b) == [b"%05d" % i for i in range(200)]
    assert a.records
    assert b.records


async def test_three_members_join_and_leave(env: tuple[Broker, Any]) -> None:
    broker, make = env
    a, b = make().start(), make().start()
    await wait_for(lambda: balanced(a, b))
    c = make(assignors=["roundrobin"]).start()
    await wait_for(lambda: balanced(a, b, c))
    # c only speaks roundrobin, so the group must have switched to it.
    group = broker.groups.describe("g")
    assert group is not None
    assert group.protocol == "roundrobin"
    assert all(len(s) == 2 for s in owned(a, b, c))

    await produce(broker, 90)
    await wait_for(lambda: sum(len(r.records) for r in (a, b, c)) >= 90)
    await b.stop()
    await wait_for(lambda: balanced(a, c))
    await produce(broker, 60, start=90)
    await wait_for(lambda: len(set(values(a, b, c))) == 150)
    assert set(values(a, b, c)) == {b"%05d" % i for i in range(150)}


async def test_session_timeout_hands_partitions_to_survivors(
    env: tuple[Broker, Any],
) -> None:
    _, make = env
    a, b = make().start(), make().start()
    await wait_for(lambda: balanced(a, b))
    # b's process freezes: no polls, no heartbeats, no LeaveGroup.
    await b.halt()
    assert b.consumer._heartbeat is not None
    b.consumer._heartbeat.cancel()
    await wait_for(lambda: len(a.consumer.assignment()) == PARTITIONS, within=10)
    group_after = a.consumer.generation
    assert group_after >= 3


async def test_stale_generation_commit_is_fenced(env: tuple[Broker, Any]) -> None:
    _, make = env
    a = make(enable_auto_commit=False).start()
    await wait_for(lambda: len(a.consumer.assignment()) == PARTITIONS)
    await a.halt()
    current = a.consumer.generation
    a.consumer.generation = current - 1
    with pytest.raises(MQError) as info:
        await a.consumer.commit({(TOPIC, 0): 1})
    assert info.value.code is ErrorCode.ILLEGAL_GENERATION
    assert a.consumer._rejoin.is_set()
    a.consumer.generation = current
    a.start()
    await wait_for(lambda: a.consumer.generation > current)


async def test_committed_offsets_resume_after_restart(
    start_broker: StartBroker, tmp_path: Path
) -> None:
    data = tmp_path / "resume"
    broker = await start_broker(data)
    broker.topics.create(TOPIC, PARTITIONS)
    await produce(broker, 120)
    bootstrap = f"127.0.0.1:{broker.port}"
    first = Runner(Consumer(bootstrap, group_id="g", **FAST)).start()
    await wait_for(lambda: len(first.records) == 120)
    await first.stop()  # commits positions before leaving
    port = broker.port
    await broker.stop(drain=1)

    again = await start_broker(data, port=port)
    await produce(again, 30, start=120)
    second = Runner(Consumer(bootstrap, group_id="g", **FAST)).start()
    await wait_for(lambda: len(second.records) >= 30)
    await asyncio.sleep(0.2)
    assert values(second) == [b"%05d" % i for i in range(120, 150)]
    await second.stop()


async def test_manual_commit_without_auto_commit(env: tuple[Broker, Any]) -> None:
    broker, make = env
    await produce(broker, 40)
    a = make(enable_auto_commit=False).start()
    await wait_for(lambda: len(a.records) == 40)
    await a.halt()
    partition_zero = (TOPIC, 0)
    assert await a.consumer.committed(partition_zero) is None
    await a.consumer.commit()
    assert await a.consumer.committed(partition_zero) == a.consumer.position(
        partition_zero
    )


async def test_subscription_rules(broker: Broker) -> None:
    bootstrap = f"127.0.0.1:{broker.port}"
    with pytest.raises(MQError):
        Consumer(bootstrap).subscribe([TOPIC])
    consumer = Consumer(bootstrap, group_id="g")
    with pytest.raises(ValueError, match="at least one"):
        consumer.subscribe([])
    consumer.subscribe([TOPIC])
    with pytest.raises(MQError, match="subscribed"):
        consumer.assign([(TOPIC, 0)])
    await consumer.close()
    with pytest.raises(ValueError, match="assignors"):
        Consumer(bootstrap, assignors=["sticky"])
    with pytest.raises(ValueError, match="heartbeat"):
        Consumer(bootstrap, heartbeat_interval_ms=10_000, session_timeout_ms=5000)
