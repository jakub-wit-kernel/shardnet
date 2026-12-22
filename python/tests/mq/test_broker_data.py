# SPDX-License-Identifier: Apache-2.0
"""Produce, fetch and list-offsets against a real broker."""

from __future__ import annotations

import asyncio

import pytest

from shardnet.mq import messages as m
from shardnet.mq.broker import Broker
from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.records import build_batch, decode_batch, iter_batches

from .conftest import OpenRaw, StartBroker
from .helpers import RawConnection, wait_for


def batch(*values: bytes, ts: int = 1000) -> bytes:
    return build_batch([(None, v, [], ts) for v in values])


def produce_req(
    topic: str, partition: int, data: bytes, acks: int = 1
) -> m.ProduceRequest:
    return m.ProduceRequest(
        acks, 5000, [m.ProduceTopic(topic, [m.ProducePartition(partition, data)])]
    )


def fetch_req(
    topic: str,
    partition: int,
    offset: int,
    *,
    wait: int = 0,
    min_bytes: int = 0,
    max_bytes: int = 1 << 20,
    part_bytes: int = 1 << 20,
) -> m.FetchRequest:
    return m.FetchRequest(
        wait,
        min_bytes,
        max_bytes,
        [m.FetchTopic(topic, [m.FetchPartition(partition, offset, part_bytes)])],
    )


def values(data: bytes) -> list[bytes | None]:
    return [r.value for _, v in iter_batches(data) for r in decode_batch(v)]


async def produce(
    conn: RawConnection, topic: str, partition: int, data: bytes, acks: int = 1
) -> m.ProducePartitionResult:
    resp = await conn.call(m.ApiKey.PRODUCE, produce_req(topic, partition, data, acks))
    assert isinstance(resp, m.ProduceResponse)
    return resp.topics[0].partitions[0]


async def fetch(
    conn: RawConnection, *args: object, version: int = 1, **kwargs: int
) -> m.FetchPartitionResult:
    resp = await conn.call(m.ApiKey.FETCH, fetch_req(*args, **kwargs), version)  # type: ignore[arg-type]
    assert isinstance(resp, m.FetchResponse)
    return resp.topics[0].partitions[0]


@pytest.fixture
async def conn(open_raw: OpenRaw, broker: Broker) -> RawConnection:
    broker.topics.create("t", 2)
    return await open_raw(broker)


async def test_produce_then_fetch(conn: RawConnection) -> None:
    first = await produce(conn, "t", 0, batch(b"a", b"b"))
    assert (first.error, first.base_offset, first.log_start_offset) == (0, 0, 0)
    second = await produce(conn, "t", 0, batch(b"c") + batch(b"d"))
    assert second.base_offset == 2
    got = await fetch(conn, "t", 0, 0)
    assert got.error == 0
    assert got.high_watermark == 4
    assert got.log_start_offset == 0
    assert values(got.records) == [b"a", b"b", b"c", b"d"]
    # Fetches return whole batches; the client skips records below its offset.
    mid = await fetch(conn, "t", 0, 1)
    assert values(mid.records) == [b"a", b"b", b"c", b"d"]
    tail = await fetch(conn, "t", 0, 3)
    assert values(tail.records) == [b"d"]
    empty = await fetch(conn, "t", 0, 4)
    assert (empty.error, empty.records) == (0, b"")


async def test_fetch_v0_has_no_log_start_offset(conn: RawConnection) -> None:
    await produce(conn, "t", 1, batch(b"x"))
    got = await fetch(conn, "t", 1, 0, version=0)
    assert got.log_start_offset == -1
    assert values(got.records) == [b"x"]


async def test_produce_errors_per_partition(conn: RawConnection) -> None:
    unknown = await produce(conn, "nope", 0, batch(b"x"))
    assert unknown.error == ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
    bad_partition = await produce(conn, "t", 7, batch(b"x"))
    assert bad_partition.error == ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
    corrupt = bytearray(batch(b"x"))
    corrupt[-1] ^= 1
    assert (
        await produce(conn, "t", 0, bytes(corrupt))
    ).error == ErrorCode.CORRUPT_MESSAGE
    too_big = await produce(conn, "t", 0, batch(b"x" * 20_000))
    assert too_big.error == ErrorCode.MESSAGE_TOO_LARGE
    assert (await fetch(conn, "t", 0, 0)).high_watermark == 0


async def test_invalid_acks(conn: RawConnection) -> None:
    with pytest.raises(MQError) as info:
        await conn.call(m.ApiKey.PRODUCE, produce_req("t", 0, batch(b"x"), acks=3))
    assert info.value.code is ErrorCode.INVALID_REQUEST


async def test_acks_zero_sends_no_response(conn: RawConnection, broker: Broker) -> None:
    conn.send(m.ApiKey.PRODUCE, produce_req("t", 0, batch(b"quiet"), acks=0))
    rid = conn.send(m.ApiKey.METADATA, m.MetadataRequest(None))
    frame = await conn.receive()
    assert frame.request_id == rid
    assert broker.topics.partition("t", 0).high_watermark == 1


async def test_acks_all_is_durable(conn: RawConnection, broker: Broker) -> None:
    await produce(conn, "t", 0, batch(b"x"), acks=m.ACKS_ALL)
    assert not broker.topics.partition("t", 0).log.dirty


async def test_fetch_out_of_range_reports_bounds(conn: RawConnection) -> None:
    await produce(conn, "t", 0, batch(b"a"))
    got = await fetch(conn, "t", 0, 5)
    assert got.error == ErrorCode.OFFSET_OUT_OF_RANGE
    assert (got.high_watermark, got.log_start_offset) == (1, 0)
    missing = await fetch(conn, "nope", 0, 0)
    assert missing.error == ErrorCode.UNKNOWN_TOPIC_OR_PARTITION


async def test_fetch_byte_budgets(conn: RawConnection) -> None:
    for i in range(5):
        await produce(conn, "t", 0, batch(bytes([65 + i]) * 100))
    one = await fetch(conn, "t", 0, 0, part_bytes=10)
    assert values(one.records) == [b"A" * 100]  # first batch even if too big
    two = await fetch(conn, "t", 0, 0, part_bytes=400)
    assert len(values(two.records)) == 2
    resp = await conn.call(
        m.ApiKey.FETCH,
        m.FetchRequest(
            0,
            0,
            1,
            [
                m.FetchTopic(
                    "t",
                    [m.FetchPartition(0, 0, 1 << 20), m.FetchPartition(1, 0, 1 << 20)],
                )
            ],
        ),
        1,
    )
    assert isinstance(resp, m.FetchResponse)
    p0, p1 = resp.topics[0].partitions
    assert len(values(p0.records)) == 1
    assert p1.records == b""


async def test_list_offsets(conn: RawConnection) -> None:
    await produce(conn, "t", 0, batch(b"a", ts=100))
    await produce(conn, "t", 0, batch(b"b", ts=200))
    req = m.ListOffsetsRequest(
        [
            m.ListOffsetsTopic(
                "t",
                [
                    m.ListOffsetsPartition(0, m.EARLIEST_TIMESTAMP),
                    m.ListOffsetsPartition(0, m.LATEST_TIMESTAMP),
                    m.ListOffsetsPartition(0, 150),
                    m.ListOffsetsPartition(9, m.LATEST_TIMESTAMP),
                ],
            )
        ]
    )
    resp = await conn.call(m.ApiKey.LIST_OFFSETS, req)
    assert isinstance(resp, m.ListOffsetsResponse)
    got = [(p.error, p.offset) for p in resp.topics[0].partitions]
    assert got == [(0, 0), (0, 2), (0, 1), (ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, -1)]


async def test_data_survives_restart(
    open_raw: OpenRaw, start_broker: StartBroker, tmp_path: object
) -> None:
    broker = await start_broker()
    broker.topics.create("keep", 1)
    conn = await open_raw(broker)
    await produce(conn, "keep", 0, batch(b"1", b"2"))
    data_dir = broker.config.data_dir
    await broker.stop(drain=1)
    again = await start_broker(data_dir)
    conn = await open_raw(again)
    got = await fetch(conn, "keep", 0, 0)
    assert values(got.records) == [b"1", b"2"]


async def test_long_poll_wakes_on_append(
    open_raw: OpenRaw, conn: RawConnection, broker: Broker
) -> None:
    loop = asyncio.get_running_loop()
    rid = conn.send(m.ApiKey.FETCH, fetch_req("t", 1, 0, wait=5000, min_bytes=1), 1)
    await wait_for(lambda: broker.inflight_requests == 1)
    started = loop.time()
    writer = await open_raw(broker)
    await produce(writer, "t", 1, batch(b"wake"))
    frame = await conn.receive()
    assert frame.request_id == rid
    assert loop.time() - started < 1.0
    resp = m.decode_response(frame, m.APIS[m.ApiKey.FETCH], 1)
    assert isinstance(resp, m.FetchResponse)
    assert values(resp.topics[0].partitions[0].records) == [b"wake"]


async def test_long_poll_times_out_empty(conn: RawConnection) -> None:
    loop = asyncio.get_running_loop()
    started = loop.time()
    got = await fetch(conn, "t", 0, 0, wait=150, min_bytes=1)
    elapsed = loop.time() - started
    assert got.records == b""
    assert got.error == 0
    assert 0.14 <= elapsed < 2.0


async def test_long_poll_waits_for_min_bytes(
    open_raw: OpenRaw, conn: RawConnection, broker: Broker
) -> None:
    rid = conn.send(m.ApiKey.FETCH, fetch_req("t", 0, 0, wait=5000, min_bytes=200), 1)
    writer = await open_raw(broker)
    await produce(writer, "t", 0, batch(b"small"))
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.2):
            await conn.receive()
    await produce(writer, "t", 0, batch(b"x" * 300))
    frame = await conn.receive()
    assert frame.request_id == rid
    resp = m.decode_response(frame, m.APIS[m.ApiKey.FETCH], 1)
    assert isinstance(resp, m.FetchResponse)
    assert len(values(resp.topics[0].partitions[0].records)) == 2


async def test_long_poll_ends_when_topic_is_deleted(
    conn: RawConnection, broker: Broker
) -> None:
    rid = conn.send(m.ApiKey.FETCH, fetch_req("t", 0, 0, wait=5000, min_bytes=1), 1)
    await wait_for(lambda: broker.inflight_requests == 1)
    await broker.delete_topic("t")
    frame = await conn.receive()
    assert frame.request_id == rid
    resp = m.decode_response(frame, m.APIS[m.ApiKey.FETCH], 1)
    assert isinstance(resp, m.FetchResponse)
    assert resp.topics[0].partitions[0].error == ErrorCode.UNKNOWN_TOPIC_OR_PARTITION


async def test_pipelined_requests_answer_out_of_order(conn: RawConnection) -> None:
    slow = conn.send(m.ApiKey.FETCH, fetch_req("t", 0, 0, wait=300, min_bytes=1), 1)
    fast = conn.send(m.ApiKey.METADATA, m.MetadataRequest(None))
    first, second = await conn.receive(), await conn.receive()
    assert (first.request_id, second.request_id) == (fast, slow)


async def test_stop_answers_pending_long_polls(
    open_raw: OpenRaw, start_broker: StartBroker
) -> None:
    broker = await start_broker()
    broker.topics.create("t", 1)
    conn = await open_raw(broker)
    rid = conn.send(m.ApiKey.FETCH, fetch_req("t", 0, 0, wait=30_000, min_bytes=1), 1)
    await wait_for(lambda: broker.inflight_requests == 1)
    loop = asyncio.get_running_loop()
    started = loop.time()
    stopping = asyncio.create_task(broker.stop(drain=5))
    frame = await conn.receive()
    assert frame.request_id == rid
    await stopping
    assert loop.time() - started < 2


async def test_inflight_limit_applies_backpressure(
    open_raw: OpenRaw, start_broker: StartBroker
) -> None:
    broker = await start_broker(max_inflight=2)
    broker.topics.create("t", 1)
    conn = await open_raw(broker)
    short = conn.send(m.ApiKey.FETCH, fetch_req("t", 0, 0, wait=200, min_bytes=1), 1)
    conn.send(m.ApiKey.FETCH, fetch_req("t", 0, 0, wait=10_000, min_bytes=1), 1)
    meta = conn.send(m.ApiKey.METADATA, m.MetadataRequest(None))
    # With both slots taken by polls, the metadata request is not even read
    # until the short poll ends; it is then answered while the other waits.
    assert (await conn.receive()).request_id == short
    assert (await conn.receive()).request_id == meta


async def test_fetch_fills_but_never_exceeds_the_frame(
    open_raw: OpenRaw, start_broker: StartBroker
) -> None:
    broker = await start_broker(max_frame_bytes="20KiB")
    conn = await open_raw(broker)
    resp = await conn.call(
        m.ApiKey.CREATE_TOPICS,
        m.CreateTopicsRequest(
            [
                m.CreatableTopic(name, 2, [m.ConfigEntry("max_batch_bytes", size)])
                for name, size in (("big", "19KiB"), ("huge", "20KiB"))
            ]
        ),
    )
    assert isinstance(resp, m.CreateTopicsResponse)
    assert [r.error for r in resp.topics] == [0, ErrorCode.INVALID_CONFIG]
    await produce(conn, "big", 0, batch(b"x" * 19000))
    for i in range(30):
        await produce(conn, "big", 1, batch(bytes([i]) * 1000))
    both = await conn.call(
        m.ApiKey.FETCH,
        m.FetchRequest(
            0,
            0,
            1 << 20,
            [
                m.FetchTopic(
                    "big",
                    [m.FetchPartition(1, 0, 1 << 20), m.FetchPartition(0, 0, 1 << 20)],
                )
            ],
        ),
        1,
    )
    assert isinstance(both, m.FetchResponse)
    small, large = both.topics[0].partitions
    assert 15 <= len(values(small.records)) < 30
    assert large.records == b""
    alone = await fetch(conn, "big", 0, 0)
    assert values(alone.records) == [b"x" * 19000]
