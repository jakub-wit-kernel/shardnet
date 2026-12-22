# SPDX-License-Identifier: Apache-2.0
"""Consumer with manual assignment: positions, seeking, resets, commits."""

from __future__ import annotations

import asyncio

import pytest

from shardnet.mq.broker import Broker
from shardnet.mq.consumer import Consumer, ConsumerRecord
from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.producer import Producer


@pytest.fixture
async def bootstrap(broker: Broker) -> str:
    broker.topics.create("t", 2, {"segment_bytes": "4KiB", "max_batch_bytes": "1KiB"})
    return f"127.0.0.1:{broker.port}"


async def fill(
    bootstrap: str, partition: int, count: int, start: int = 0, pad: int = 0
) -> None:
    async with Producer(bootstrap, linger_ms=0, max_batch_bytes=256) as producer:
        futures = [
            await producer.send(
                "t", b"%04d" % i + b"." * pad, partition=partition, timestamp=i * 10
            )
            for i in range(start, start + count)
        ]
        await asyncio.gather(*futures)


async def poll_until(consumer: Consumer, count: int) -> list[ConsumerRecord]:
    out: list[ConsumerRecord] = []
    async with asyncio.timeout(10):
        while len(out) < count:
            out += await consumer.poll(timeout_ms=200)
    return out


async def test_reads_from_beginning_in_order(bootstrap: str) -> None:
    await fill(bootstrap, 0, 50)
    async with Consumer(bootstrap, auto_offset_reset="earliest") as consumer:
        consumer.assign([("t", 0)])
        records = await poll_until(consumer, 50)
        assert [r.offset for r in records] == list(range(50))
        assert records[7].value == b"0007"
        assert records[7].timestamp == 70
        assert consumer.position(("t", 0)) == 50
        assert await consumer.poll(timeout_ms=50) == []


async def test_latest_reset_only_sees_new_records(bootstrap: str) -> None:
    await fill(bootstrap, 1, 5)
    async with Consumer(bootstrap) as consumer:
        consumer.assign([("t", 1)])
        assert await consumer.poll(timeout_ms=50) == []
        assert consumer.position(("t", 1)) == 5
        await fill(bootstrap, 1, 3, start=5)
        records = await poll_until(consumer, 3)
        assert [r.value for r in records] == [b"0005", b"0006", b"0007"]


async def test_poll_long_polls_until_data_arrives(bootstrap: str) -> None:
    async with Consumer(bootstrap, fetch_max_wait_ms=5000) as consumer:
        consumer.assign([("t", 0)])
        await consumer.poll(timeout_ms=10)
        loop = asyncio.get_running_loop()
        polling = asyncio.create_task(consumer.poll(timeout_ms=5000))
        await asyncio.sleep(0.1)
        started = loop.time()
        await fill(bootstrap, 0, 1)
        records = await polling
        assert [r.value for r in records] == [b"0000"]
        assert loop.time() - started < 2


async def test_max_records_and_buffering(bootstrap: str) -> None:
    await fill(bootstrap, 0, 30)
    await fill(bootstrap, 1, 30)
    async with Consumer(bootstrap, auto_offset_reset="earliest") as consumer:
        consumer.assign([("t", 0), ("t", 1)])
        first = await consumer.poll(max_records=10)
        assert len(first) == 10
        assert {r.partition for r in first} == {0, 1}
        rest = await poll_until(consumer, 50)
        everything = first + rest
        for partition in (0, 1):
            offsets = [r.offset for r in everything if r.partition == partition]
            assert offsets == list(range(30))


async def test_seek(bootstrap: str) -> None:
    await fill(bootstrap, 0, 20)
    async with Consumer(bootstrap, auto_offset_reset="earliest") as consumer:
        consumer.assign([("t", 0)])
        await poll_until(consumer, 20)
        consumer.seek(("t", 0), 15)
        assert [r.offset for r in await poll_until(consumer, 5)] == [15, 16, 17, 18, 19]
        await consumer.seek_to_beginning()
        assert consumer.position(("t", 0)) == 0
        await consumer.seek_to_end([("t", 0)])
        assert consumer.position(("t", 0)) == 20
        await consumer.seek_to_timestamp(105)
        assert consumer.position(("t", 0)) == 11
        with pytest.raises(MQError):
            consumer.seek(("t", 1), 0)
        with pytest.raises(ValueError, match=">= 0"):
            consumer.seek(("t", 0), -1)


async def test_out_of_range_resets(broker: Broker, bootstrap: str) -> None:
    await fill(bootstrap, 0, 10)
    async with Consumer(bootstrap, auto_offset_reset="earliest") as consumer:
        consumer.assign([("t", 0)])
        consumer.seek(("t", 0), 500)
        records = await poll_until(consumer, 10)
        assert records[0].offset == 0
    async with Consumer(bootstrap, auto_offset_reset="none") as strict:
        strict.assign([("t", 0)])
        with pytest.raises(MQError) as info:
            await strict.poll(timeout_ms=100)
        assert info.value.code is ErrorCode.OFFSET_OUT_OF_RANGE
        strict.seek(("t", 0), 500)
        with pytest.raises(MQError, match="out of range"):
            await strict.poll(timeout_ms=100)


async def test_resets_after_retention_removed_old_data(
    broker: Broker, bootstrap: str
) -> None:
    await fill(bootstrap, 0, 200, pad=100)
    async with Consumer(bootstrap, auto_offset_reset="earliest") as consumer:
        consumer.assign([("t", 0)])
        consumer.seek(("t", 0), 0)
        part = broker.topics.partition("t", 0)
        part.log.config = part.log.config.with_overrides({"retention_bytes": "4KiB"})
        await part.maintain()
        start = part.log_start_offset
        assert start > 0
        records = await poll_until(consumer, 200 - start)
        assert records[0].offset == start


async def test_standalone_commits(bootstrap: str) -> None:
    await fill(bootstrap, 0, 10)
    async with Consumer(
        bootstrap, group_id="g", auto_offset_reset="earliest"
    ) as consumer:
        consumer.assign([("t", 0)])
        await poll_until(consumer, 4)
        consumer.seek(("t", 0), 4)
        await consumer.commit()
        assert await consumer.committed(("t", 0)) == 4
        assert await consumer.committed(("t", 1)) is None
        await consumer.commit({("t", 1): 0})
    async with Consumer(bootstrap, group_id="g", auto_offset_reset="none") as again:
        again.assign([("t", 0)])
        records = await poll_until(again, 6)
        assert records[0].offset == 4


async def test_commit_requires_a_group(bootstrap: str) -> None:
    async with Consumer(bootstrap) as consumer:
        consumer.assign([("t", 0)])
        with pytest.raises(MQError) as info:
            await consumer.commit({("t", 0): 1})
        assert info.value.code is ErrorCode.INVALID_GROUP_ID
        with pytest.raises(MQError):
            await consumer.committed(("t", 0))


async def test_unknown_partition_is_skipped(bootstrap: str) -> None:
    async with Consumer(bootstrap, auto_offset_reset="earliest") as consumer:
        consumer.assign([("t", 0)])
        consumer.seek(("t", 0), 0)
        consumer._assigned.add(("missing", 0))
        consumer._positions[("missing", 0)] = 0
        assert await consumer.poll(timeout_ms=50) == []


async def test_closed_consumer_refuses_to_poll(bootstrap: str) -> None:
    consumer = Consumer(bootstrap)
    await consumer.close()
    with pytest.raises(MQError, match="closed"):
        await consumer.poll()


def test_invalid_reset_policy() -> None:
    with pytest.raises(ValueError, match="auto_offset_reset"):
        Consumer("127.0.0.1:1", auto_offset_reset="sometimes")  # type: ignore[arg-type]


async def test_pause_and_resume(bootstrap: str) -> None:
    await fill(bootstrap, 0, 30)
    await fill(bootstrap, 1, 30)
    async with Consumer(bootstrap, auto_offset_reset="earliest") as consumer:
        consumer.assign([("t", 0), ("t", 1)])
        first = await consumer.poll(max_records=4)
        seen = {p: [r.offset for r in first if r.partition == p] for p in (0, 1)}
        consumer.pause(("t", 1))
        assert consumer.paused() == {("t", 1)}
        rest = await poll_until(consumer, 30 - len(seen[0]))
        assert {r.partition for r in rest} == {0}
        assert await consumer.poll(timeout_ms=50) == []
        assert consumer.position(("t", 1)) == len(seen[1])
        consumer.resume(("t", 1), ("t", 0))
        assert consumer.paused() == set()
        later = await poll_until(consumer, 30 - len(seen[1]))
        assert seen[1] + [r.offset for r in later] == list(range(30))
        with pytest.raises(MQError):
            consumer.pause(("t", 9))


async def test_reassignment_drops_pauses(bootstrap: str) -> None:
    async with Consumer(bootstrap) as consumer:
        consumer.assign([("t", 0), ("t", 1)])
        consumer.pause(("t", 0), ("t", 1))
        consumer.assign([("t", 1)])
        assert consumer.paused() == {("t", 1)}
        assert await consumer.poll(timeout_ms=30) == []
