# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import struct
from pathlib import Path

import pytest

from shardnet.common.errors import ShardnetError
from shardnet.mq import messages as m
from shardnet.mq.broker import Broker
from shardnet.mq.codec import HEADER_SIZE, Frame, encode_frame
from shardnet.mq.errors import ErrorCode, MQError

from .conftest import OpenRaw, StartBroker, broker_config
from .helpers import wait_for


async def test_api_versions_lists_served_apis(
    open_raw: OpenRaw, broker: Broker
) -> None:
    conn = await open_raw(broker)
    resp = await conn.call(m.ApiKey.API_VERSIONS, m.ApiVersionsRequest())
    assert isinstance(resp, m.ApiVersionsResponse)
    served = {r.api_key: (r.min_version, r.max_version) for r in resp.apis}
    assert served[m.ApiKey.API_VERSIONS] == (0, 0)
    assert set(served) == set(broker.handlers.table)


async def test_topic_admin_round_trip(open_raw: OpenRaw, broker: Broker) -> None:
    conn = await open_raw(broker)
    created = await conn.call(
        m.ApiKey.CREATE_TOPICS,
        m.CreateTopicsRequest(
            [
                m.CreatableTopic("orders", 3, [m.ConfigEntry("fsync", "never")]),
                m.CreatableTopic("bad/name", 1),
                m.CreatableTopic("cfg", 1, [m.ConfigEntry("fsync", "sometimes")]),
            ]
        ),
    )
    assert isinstance(created, m.CreateTopicsResponse)
    assert [(t.name, t.error) for t in created.topics] == [
        ("orders", 0),
        ("bad/name", ErrorCode.INVALID_TOPIC),
        ("cfg", ErrorCode.INVALID_CONFIG),
    ]
    again = await conn.call(
        m.ApiKey.CREATE_TOPICS, m.CreateTopicsRequest([m.CreatableTopic("orders", 1)])
    )
    assert isinstance(again, m.CreateTopicsResponse)
    assert again.topics[0].error == ErrorCode.TOPIC_ALREADY_EXISTS

    meta = await conn.call(m.ApiKey.METADATA, m.MetadataRequest(["orders", "nope"]))
    assert isinstance(meta, m.MetadataResponse)
    assert meta.port == broker.port
    assert [(t.name, t.error, t.partitions) for t in meta.topics] == [
        ("orders", 0, 3),
        ("nope", ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, 0),
    ]

    listing = await conn.call(m.ApiKey.LIST_TOPICS, m.ListTopicsRequest())
    assert isinstance(listing, m.ListTopicsResponse)
    (orders,) = listing.topics
    assert [p.partition for p in orders.partitions] == [0, 1, 2]
    assert {c.key: c.value for c in orders.configs}["fsync"] == "never"

    deleted = await conn.call(
        m.ApiKey.DELETE_TOPICS, m.DeleteTopicsRequest(["orders", "orders"])
    )
    assert isinstance(deleted, m.DeleteTopicsResponse)
    assert [t.error for t in deleted.topics] == [
        0,
        ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
    ]
    meta = await conn.call(m.ApiKey.METADATA, m.MetadataRequest(None))
    assert isinstance(meta, m.MetadataResponse)
    assert meta.topics == []


async def test_unsupported_version_gets_an_error_frame(
    open_raw: OpenRaw, broker: Broker
) -> None:
    conn = await open_raw(broker)
    with pytest.raises(MQError) as info:
        await conn.call(m.ApiKey.METADATA, m.MetadataRequest(None), version=5)
    assert info.value.code is ErrorCode.UNSUPPORTED_VERSION
    # The connection survives a per-request error.
    assert await conn.call(m.ApiKey.METADATA, m.MetadataRequest(None))


async def test_unknown_api_and_bad_body(open_raw: OpenRaw, broker: Broker) -> None:
    conn = await open_raw(broker)
    conn.writer.write(encode_frame(Frame(4242, 0, 9, b"")))
    frame = await conn.receive()
    assert frame.is_error
    assert frame.request_id == 9
    body = m.ErrorBody.from_bytes(frame.payload)
    assert body.error == ErrorCode.INVALID_REQUEST
    conn.writer.write(encode_frame(Frame(m.ApiKey.DELETE_TOPICS, 0, 10, b"\x00")))
    frame = await conn.receive()
    assert m.ErrorBody.from_bytes(frame.payload).error == ErrorCode.INVALID_REQUEST


@pytest.mark.parametrize(
    "payload",
    [
        b"GET / HTTP/1.1\r\nHost: x\r\n\r\n",
        encode_frame(Frame(1, 0, 1, b""))[:2] + b"\x07" + b"\x00" * 30,
    ],
)
async def test_garbage_closes_the_connection(
    open_raw: OpenRaw, broker: Broker, payload: bytes
) -> None:
    conn = await open_raw(broker)
    conn.writer.write(payload)
    assert await conn.closed_by_peer()
    await wait_for(lambda: broker.connection_count == 0)


async def test_oversized_frame_closes_the_connection(
    open_raw: OpenRaw, start_broker: StartBroker
) -> None:
    broker = await start_broker(max_frame_bytes="32KiB")
    conn = await open_raw(broker)
    header = bytearray(encode_frame(Frame(1, 0, 1, b"")))
    struct.pack_into(">I", header, 12, 33 * 1024)
    conn.writer.write(bytes(header[:HEADER_SIZE]))
    assert await conn.closed_by_peer()


async def test_response_frames_from_clients_are_refused(
    open_raw: OpenRaw, broker: Broker
) -> None:
    conn = await open_raw(broker)
    conn.writer.write(encode_frame(Frame(1, 0, 1, b"", flags=1)))
    assert await conn.closed_by_peer()


async def test_connection_limit(open_raw: OpenRaw, start_broker: StartBroker) -> None:
    broker = await start_broker(max_connections=1)
    first = await open_raw(broker)
    assert await first.call(m.ApiKey.METADATA, m.MetadataRequest(None))
    second = await open_raw(broker)
    assert await second.closed_by_peer()
    await first.close()
    await wait_for(lambda: broker.connection_count == 0)
    third = await open_raw(broker)
    assert await third.call(m.ApiKey.METADATA, m.MetadataRequest(None))


async def test_idle_connections_are_closed(
    open_raw: OpenRaw, start_broker: StartBroker
) -> None:
    broker = await start_broker(idle_timeout="100ms")
    conn = await open_raw(broker)
    assert await conn.closed_by_peer()


async def test_data_directory_is_locked(broker: Broker, tmp_path: Path) -> None:
    other = Broker(broker_config(tmp_path / "data"))
    with pytest.raises(ShardnetError, match="in use"):
        await other.start()


async def test_topics_persist_across_restart(
    start_broker: StartBroker, tmp_path: Path
) -> None:
    data = tmp_path / "persist"
    first = await start_broker(data)
    first.topics.create("kept", 2)
    await first.stop(drain=1)
    second = await start_broker(data)
    topic = second.topics.get("kept")
    assert topic is not None
    assert len(topic.partitions) == 2


async def test_stop_closes_clients_and_refuses_new_work(
    open_raw: OpenRaw, broker: Broker
) -> None:
    conn = await open_raw(broker)
    assert await conn.call(m.ApiKey.METADATA, m.MetadataRequest(None))
    await broker.stop(drain=1)
    assert await conn.closed_by_peer()
    with pytest.raises(ConnectionRefusedError):
        await asyncio.open_connection("127.0.0.1", broker.port)
    await broker.stop(drain=1)
