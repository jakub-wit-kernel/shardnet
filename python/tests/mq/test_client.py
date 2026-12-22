# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio

import pytest

from shardnet.mq import messages as m
from shardnet.mq.broker import Broker
from shardnet.mq.client import BrokerConnection, Client, expect
from shardnet.mq.codec import Frame, FrameDecoder, encode_frame
from shardnet.mq.errors import ErrorCode, MQError

from .conftest import StartBroker
from .helpers import wait_for


async def test_connect_negotiates_versions(broker: Broker) -> None:
    conn = await BrokerConnection.connect("127.0.0.1", broker.port)
    assert conn.version(m.ApiKey.FETCH) == 1
    assert conn.version(m.ApiKey.JOIN_GROUP) == 1
    assert conn.version(m.ApiKey.METADATA) == 0
    await conn.close()
    assert conn.closed


async def test_concurrent_requests_complete_out_of_order(broker: Broker) -> None:
    broker.topics.create("t", 1)
    client = Client(f"127.0.0.1:{broker.port}")
    poll = asyncio.create_task(
        client.call(
            m.ApiKey.FETCH,
            m.FetchRequest(
                300, 1, 1 << 20, [m.FetchTopic("t", [m.FetchPartition(0, 0, 1000)])]
            ),
            m.FetchResponse,
        )
    )
    meta = await client.call(
        m.ApiKey.METADATA, m.MetadataRequest(None), m.MetadataResponse
    )
    assert not poll.done()
    assert [t.name for t in meta.topics] == ["t"]
    assert (await poll).topics[0].partitions[0].records == b""
    await client.close()


async def test_connection_refused_is_a_network_error(broker: Broker) -> None:
    port = broker.port
    await broker.stop(drain=0)
    with pytest.raises(MQError) as info:
        await BrokerConnection.connect("127.0.0.1", port, connect_timeout=2)
    assert info.value.code is ErrorCode.NETWORK_ERROR
    assert info.value.retriable


async def test_pending_requests_fail_when_the_broker_goes_away(broker: Broker) -> None:
    broker.topics.create("t", 1)
    conn = await BrokerConnection.connect("127.0.0.1", broker.port)
    poll = asyncio.create_task(
        conn.request(
            m.ApiKey.FETCH,
            m.FetchRequest(
                10_000, 1, 1000, [m.FetchTopic("t", [m.FetchPartition(0, 0, 1000)])]
            ),
        )
    )
    await asyncio.sleep(0.05)
    await broker.stop(drain=0)
    # The stopping broker answers the poll (empty) or drops the connection.
    (outcome,) = await asyncio.gather(poll, return_exceptions=True)
    if isinstance(outcome, MQError):
        assert outcome.code is ErrorCode.NETWORK_ERROR
    else:
        assert isinstance(outcome, m.FetchResponse)
    await wait_for(lambda: conn.closed)
    with pytest.raises(MQError) as info:
        await conn.request(m.ApiKey.METADATA, m.MetadataRequest(None))
    assert info.value.code is ErrorCode.NETWORK_ERROR
    await conn.close()


async def test_request_timeout(broker: Broker) -> None:
    broker.topics.create("t", 1)
    conn = await BrokerConnection.connect("127.0.0.1", broker.port)
    with pytest.raises(MQError) as info:
        await conn.request(
            m.ApiKey.FETCH,
            m.FetchRequest(
                5000, 1, 1000, [m.FetchTopic("t", [m.FetchPartition(0, 0, 10)])]
            ),
            time_limit=0.05,
        )
    assert info.value.code is ErrorCode.REQUEST_TIMED_OUT
    # The connection is still usable; the late response is dropped.
    assert await conn.request(m.ApiKey.METADATA, m.MetadataRequest(None))
    await conn.close()


async def test_client_reconnects_after_a_restart(
    start_broker: StartBroker,
) -> None:
    broker = await start_broker()
    client = Client(f"127.0.0.1:{broker.port}")
    await client.call(m.ApiKey.METADATA, m.MetadataRequest(None), m.MetadataResponse)
    port, data_dir = broker.port, broker.config.data_dir
    await broker.stop(drain=0)
    with pytest.raises(MQError):
        await client.call(
            m.ApiKey.METADATA, m.MetadataRequest(None), m.MetadataResponse
        )
    await start_broker(data_dir, port=port)
    meta = await client.call(
        m.ApiKey.METADATA, m.MetadataRequest(None), m.MetadataResponse
    )
    assert meta.port == port
    await client.close()
    with pytest.raises(MQError, match="closed"):
        await client.connection()


async def test_unsupported_api_is_refused_locally() -> None:
    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        decoder = FrameDecoder()
        frames: list[Frame] = []
        while not frames:
            frames = decoder.feed(await reader.read(1024))
        resp = m.ApiVersionsResponse(0, [m.ApiVersionRange(m.ApiKey.METADATA, 3, 4)])
        writer.write(encode_frame(m.encode_response(frames[0], resp)))
        await writer.drain()
        await reader.read()
        writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    conn = await BrokerConnection.connect("127.0.0.1", port)
    assert conn.version(m.ApiKey.METADATA) is None
    with pytest.raises(MQError) as info:
        await conn.request(m.ApiKey.METADATA, m.MetadataRequest(None))
    assert info.value.code is ErrorCode.UNSUPPORTED_VERSION
    await conn.close()
    server.close()
    await server.wait_closed()


def test_expect_checks_the_response_type() -> None:
    resp = m.HeartbeatResponse(0)
    assert expect(resp, m.HeartbeatResponse) is resp
    with pytest.raises(MQError) as info:
        expect(resp, m.LeaveGroupResponse)
    assert info.value.code is ErrorCode.CORRUPT_MESSAGE
    with pytest.raises(MQError):
        expect(None, m.LeaveGroupResponse)
