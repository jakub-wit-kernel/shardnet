# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from shardnet.mq import messages as m
from shardnet.mq.broker import Broker
from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.partitioner import Partitioner
from shardnet.mq.producer import Producer
from shardnet.mq.records import decode_batch, iter_batches

from .conftest import StartBroker


def stored(
    broker: Broker, topic: str, partition: int
) -> list[tuple[int, bytes | None, bytes | None]]:
    part = broker.topics.partition(topic, partition)
    data = part.read(0, 1 << 24) if part.high_watermark else b""
    return [
        (r.offset, r.key, r.value)
        for _, v in iter_batches(data)
        for r in decode_batch(v)
    ]


def batch_count(broker: Broker, topic: str, partition: int) -> int:
    part = broker.topics.partition(topic, partition)
    return sum(1 for _ in iter_batches(part.read(0, 1 << 24)))


@pytest.fixture
def bootstrap(broker: Broker) -> str:
    broker.topics.create("t", 3)
    return f"127.0.0.1:{broker.port}"


async def test_send_and_wait(broker: Broker, bootstrap: str) -> None:
    async with Producer(bootstrap) as producer:
        meta = await producer.send_and_wait(
            "t", b"hello", partition=1, headers=[("h", b"v")], timestamp=1234
        )
    assert (meta.topic, meta.partition, meta.offset, meta.timestamp) == (
        "t",
        1,
        0,
        1234,
    )
    assert stored(broker, "t", 1) == [(0, None, b"hello")]


async def test_linger_batches_records(broker: Broker, bootstrap: str) -> None:
    async with Producer(bootstrap, linger_ms=50) as producer:
        futures = [
            await producer.send("t", str(i).encode(), partition=0) for i in range(100)
        ]
        metas = await asyncio.gather(*futures)
    assert [md.offset for md in metas] == list(range(100))
    assert batch_count(broker, "t", 0) <= 3


async def test_max_batch_bytes_splits_batches(broker: Broker, bootstrap: str) -> None:
    # The linger is far longer than the test: only a full batch is sent
    # early, and close() flushes the partial one at the end.
    async with Producer(bootstrap, linger_ms=60_000, max_batch_bytes=1024) as producer:
        futures = [await producer.send("t", b"x" * 100, partition=2) for _ in range(30)]
        async with asyncio.timeout(5):
            await futures[0]
        assert not futures[-1].done()
    await asyncio.gather(*futures)
    assert batch_count(broker, "t", 2) >= 3
    assert len(stored(broker, "t", 2)) == 30


async def test_keys_choose_stable_partitions(broker: Broker, bootstrap: str) -> None:
    keys = [f"user-{i % 7}".encode() for i in range(70)]
    async with Producer(bootstrap) as producer:
        futures = [
            await producer.send("t", str(i).encode(), key=k) for i, k in enumerate(keys)
        ]
        metas = await asyncio.gather(*futures)
    expected = Partitioner()
    for key, md in zip(keys, metas, strict=True):
        assert md.partition == expected.partition("t", key, 3)
    for partition in range(3):
        values = [int(v or b"") for _, _, v in stored(broker, "t", partition)]
        assert values == sorted(values)  # per-partition order is send order


async def test_null_keys_round_robin(broker: Broker, bootstrap: str) -> None:
    async with Producer(bootstrap) as producer:
        futures = [await producer.send("t", b"v") for _ in range(9)]
        metas = await asyncio.gather(*futures)
    assert sorted(md.partition for md in metas) == [0, 0, 0, 1, 1, 1, 2, 2, 2]


async def test_acks_none_and_all(broker: Broker, bootstrap: str) -> None:
    async with Producer(bootstrap, acks=m.ACKS_NONE) as producer:
        meta = await producer.send_and_wait("t", b"fire", partition=0)
    assert meta.offset == -1
    async with Producer(bootstrap, acks=m.ACKS_ALL) as producer:
        meta = await producer.send_and_wait("t", b"durable", partition=0)
    assert meta.offset == 1
    assert not broker.topics.partition("t", 0).log.dirty


async def test_errors(broker: Broker, bootstrap: str) -> None:
    async with Producer(bootstrap, retries=0) as producer:
        with pytest.raises(MQError) as info:
            await producer.send("missing", b"x")
        assert info.value.code is ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
        with pytest.raises(MQError):
            await producer.send("t", b"x", partition=3)
        with pytest.raises(MQError) as info:
            await producer.send_and_wait("t", b"x" * 20_000, partition=0)
        assert info.value.code is ErrorCode.MESSAGE_TOO_LARGE
        ok = await producer.send_and_wait("t", b"after", partition=0)
        assert ok.offset == 0
    with pytest.raises(MQError, match="closed"):
        await producer.send("t", b"x")


@pytest.mark.parametrize(
    "kwargs",
    [{"acks": 2}, {"max_batch_bytes": 0}, {"retries": -1}, {"max_buffered_bytes": 10}],
)
def test_invalid_settings(kwargs: dict[str, int]) -> None:
    with pytest.raises(ValueError):  # noqa: PT011 - several messages
        Producer("127.0.0.1:1", **kwargs)  # type: ignore[arg-type]


async def test_buffer_limit_applies_backpressure(
    broker: Broker, bootstrap: str
) -> None:
    producer = Producer(
        bootstrap, linger_ms=20, max_batch_bytes=256, max_buffered_bytes=512
    )
    peak = 0
    futures = []
    for i in range(60):
        futures.append(await producer.send("t", b"%03d" % i + b"x" * 60, partition=1))
        peak = max(peak, producer._buffered)
    await asyncio.gather(*futures)
    assert peak <= 512
    assert len(stored(broker, "t", 1)) == 60
    await producer.close()


async def test_retries_across_a_broker_restart(
    start_broker: StartBroker, tmp_path: Path
) -> None:
    data = tmp_path / "restart"
    broker = await start_broker(data)
    broker.topics.create("t", 1)
    port = broker.port
    producer = Producer(
        f"127.0.0.1:{port}", retries=30, retry_backoff_ms=20, request_timeout=2
    )
    await producer.send_and_wait("t", b"before")
    await broker.stop(drain=0)
    pending = asyncio.create_task(producer.send_and_wait("t", b"during"))
    await asyncio.sleep(0.1)
    assert not pending.done()
    again = await start_broker(data, port=port)
    meta = await pending
    assert meta.offset == 1
    assert [v for _, _, v in stored(again, "t", 0)] == [b"before", b"during"]
    await producer.close()


async def test_flush_sends_lingering_records(broker: Broker, bootstrap: str) -> None:
    producer = Producer(bootstrap, linger_ms=60_000)
    future = await producer.send("t", b"slow", partition=0)
    await asyncio.sleep(0.05)
    assert not future.done()
    await producer.flush()
    assert future.result().offset == 0
    await producer.close()
