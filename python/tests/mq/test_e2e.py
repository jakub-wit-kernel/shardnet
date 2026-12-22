# SPDX-License-Identifier: Apache-2.0
"""Whole-system scenarios through the public API only."""

from __future__ import annotations

import asyncio
import contextlib
from collections import defaultdict

from shardnet.mq import Admin, Broker, Consumer, ConsumerRecord, Producer

from .helpers import wait_for

TOPIC = "orders"
PARTITIONS = 4
PRODUCERS = 3
PER_PRODUCER = 200
KEYS = 5


async def produce_keyed(bootstrap: str, producer_id: int) -> None:
    """Send ``PER_PRODUCER`` records, each value naming its key and sequence."""
    async with Producer(bootstrap, linger_ms=2, max_batch_bytes=512) as producer:
        futures = []
        for seq in range(PER_PRODUCER):
            key = b"p%d-k%d" % (producer_id, seq % KEYS)
            futures.append(
                await producer.send(TOPIC, b"%d" % seq, key=key, timestamp=seq)
            )
        await asyncio.gather(*futures)


async def collect(consumer: Consumer, into: list[ConsumerRecord]) -> None:
    while True:
        into += await consumer.poll(timeout_ms=100)


async def test_keyed_order_holds_across_producers_and_a_group(
    broker: Broker,
) -> None:
    bootstrap = f"127.0.0.1:{broker.port}"
    async with Admin(bootstrap) as admin:
        await admin.create_topic(TOPIC, PARTITIONS)
    consumers = [
        Consumer(
            bootstrap,
            group_id="billing",
            auto_offset_reset="earliest",
            session_timeout_ms=3000,
            heartbeat_interval_ms=100,
            fetch_max_wait_ms=50,
        )
        for _ in range(2)
    ]
    received: list[list[ConsumerRecord]] = [[], []]
    tasks = []
    try:
        for consumer, into in zip(consumers, received, strict=True):
            consumer.subscribe([TOPIC])
            tasks.append(asyncio.create_task(collect(consumer, into)))

        def balanced() -> bool:
            first, second = (c.assignment() for c in consumers)
            return len(first) == len(second) == PARTITIONS // 2 and not first & second

        await wait_for(balanced, within=10)
        await asyncio.gather(*(produce_keyed(bootstrap, p) for p in range(PRODUCERS)))
        total = PRODUCERS * PER_PRODUCER
        await wait_for(lambda: sum(map(len, received)) >= total, within=10)
    finally:
        for task in tasks:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        for consumer in consumers:
            await consumer.close()

    everything = received[0] + received[1]
    assert len(everything) == total
    assert len({(r.partition, r.offset) for r in everything}) == total
    sequences: dict[bytes, list[int]] = defaultdict(list)
    partitions: dict[bytes, set[int]] = defaultdict(set)
    for records in received:
        for record in records:
            assert record.key is not None
            assert record.value is not None
            sequences[record.key].append(int(record.value))
            partitions[record.key].add(record.partition)
    assert len(sequences) == PRODUCERS * KEYS
    for key, seqs in sequences.items():
        assert seqs == sorted(seqs), key
        assert len(seqs) == PER_PRODUCER // KEYS
        assert len(partitions[key]) == 1
    async with Admin(bootstrap) as admin:
        committed = await admin.committed_offsets("billing")
    ends = {(r.topic, r.partition): r.offset + 1 for r in everything}
    assert committed == ends
