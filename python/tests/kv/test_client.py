# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from shardnet.common.errors import ProtocolError
from shardnet.kv.client import KVClient, Message, PubSub
from shardnet.kv.config import KVConfig
from shardnet.kv.resp import ReplyError
from shardnet.kv.server import KVServer

from .netutil import TIMEOUT, eventually, running_server


@pytest.fixture
async def server() -> AsyncIterator[KVServer]:
    async with running_server() as server:
        yield server


@pytest.fixture
async def client(server: KVServer) -> AsyncIterator[KVClient]:
    async with await KVClient.connect(port=server.port, command_timeout=TIMEOUT) as c:
        yield c


async def test_execute_and_errors(client: KVClient) -> None:
    assert await client.execute("SET", "k", "v") == b"OK"
    assert await client.execute("GET", "k") == b"v"
    assert await client.execute("GET", "missing") is None
    with pytest.raises(ReplyError) as e:
        await client.execute("LPUSH", "k", "x")
    assert e.value.code == "WRONGTYPE"
    assert await client.execute("PING") == b"PONG"


async def test_concurrent_callers_are_pipelined_in_order(client: KVClient) -> None:
    replies = await asyncio.gather(*(client.execute("INCR", "n") for _ in range(300)))
    assert replies == list(range(1, 301))


async def test_pipeline(client: KVClient) -> None:
    pipe = client.pipeline().add("SET", "a", "1").add("INCR", "a").add("HGET", "a", "f")
    assert len(pipe) == 3
    replies = await pipe.execute()
    assert replies[:2] == [b"OK", 2]
    assert isinstance(replies[2], ReplyError)
    assert await pipe.execute() == []
    pipe.add("INCR", "a").add("LPOP", "a")
    with pytest.raises(ReplyError, match="WRONGTYPE"):
        await pipe.execute(raise_on_error=True)


async def test_resp3_and_connection_options(server: KVServer) -> None:
    server.engine.config.requirepass = "pw"
    async with await KVClient.connect(
        port=server.port, password="pw", protocol=3, db=4, name="worker"
    ) as c:
        await c.execute("HSET", "h", "f", "v")
        assert await c.execute("HGETALL", "h") == {b"f": b"v"}
        assert await c.execute("CLIENT", "GETNAME") == b"worker"
        assert server.engine.keyspace.dbs[4].exists(b"h")
    async with await KVClient.connect(port=server.port, password="pw", db=4) as c2:
        assert await c2.execute("HGETALL", "h") == [b"f", b"v"]
    with pytest.raises(ReplyError, match="WRONGPASS"):
        await KVClient.connect(port=server.port, password="bad")


async def test_command_timeout_closes_the_connection(server: KVServer) -> None:
    async with await KVClient.connect(port=server.port, command_timeout=0.05) as c:
        with pytest.raises(TimeoutError):
            await c.execute("BLPOP", "q", "0")
        assert c.closed
        with pytest.raises(TimeoutError):
            await c.execute("PING")


async def test_cancelled_caller_keeps_replies_in_order(
    client: KVClient, server: KVServer
) -> None:
    waiting = asyncio.ensure_future(client.execute("BLPOP", "q", "0"))
    await eventually(lambda: len(server.engine.blocking) == 1)
    waiting.cancel()
    async with await KVClient.connect(port=server.port) as other:
        await other.execute("RPUSH", "q", "x")
    assert await client.execute("ECHO", "next") == b"next"


async def test_server_disconnect_fails_pending_commands(
    client: KVClient, server: KVServer
) -> None:
    my_id = await client.execute("CLIENT", "ID")
    pending = asyncio.ensure_future(client.execute("BLPOP", "q", "0"))
    async with await KVClient.connect(port=server.port) as other:
        await eventually(lambda: len(server.engine.blocking) == 1)
        assert await other.execute("CLIENT", "KILL", "ID", my_id) == 1
    with pytest.raises(ConnectionError):
        await pending
    with pytest.raises(ConnectionError):
        await client.execute("PING")


async def test_malformed_reply_closes_the_client() -> None:
    done = asyncio.Event()

    async def bogus(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.read(100)
        writer.write(b"?what\r\n")
        await writer.drain()
        await reader.read()  # until the client hangs up
        writer.close()
        done.set()

    server = await asyncio.start_server(bogus, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server, await KVClient.connect(port=port) as c:
        with pytest.raises(ProtocolError):
            await c.execute("PING")
        assert c.closed
        await asyncio.wait_for(done.wait(), TIMEOUT)


@pytest.mark.parametrize("protocol", [2, 3])
async def test_pubsub(client: KVClient, protocol: int) -> None:
    async with await KVClient.connect(
        port=client._params["port"], protocol=protocol
    ) as c:
        ps = await c.pubsub()
    async with ps:
        await ps.subscribe("news", "sport")
        await ps.psubscribe("w*")
        assert ps.channels == {b"news", b"sport"}
        assert ps.patterns == {b"w*"}
        assert await client.execute("PUBLISH", "news", "hello") == 1
        assert await client.execute("PUBLISH", "weather", "rain") == 1
        assert await ps.get_message(TIMEOUT) == Message(b"news", b"hello")
        assert await ps.get_message(TIMEOUT) == Message(b"weather", b"rain", b"w*")
        assert await ps.ping() == ([b"pong", b""] if protocol == 2 else b"PONG")
        await ps.unsubscribe("news")
        assert ps.channels == {b"sport"}
        await ps.unsubscribe()
        await ps.punsubscribe()
        assert not ps.channels
        assert not ps.patterns
        assert await client.execute("PUBLISH", "sport", "x") == 0
        assert await ps.get_message(0.01) is None
        with pytest.raises(ValueError, match="at least one channel"):
            await ps.subscribe()


async def test_pubsub_iteration_ends_on_disconnect(
    client: KVClient, server: KVServer
) -> None:
    ps = await PubSub.connect(port=server.port)
    await ps.subscribe("c")
    for i in range(3):
        await client.execute("PUBLISH", "c", str(i))
    await client.execute("CLIENT", "KILL", "TYPE", "pubsub")
    received = [m.data async for m in ps]
    assert received == [b"0", b"1", b"2"]
    with pytest.raises(ConnectionError):
        await ps.get_message()
    await ps.close()


async def test_slow_subscriber_is_disconnected_by_the_server() -> None:
    config = KVConfig(
        port=0, client_output_buffer_limit="normal 0 0 0 pubsub 256kb 0 0"
    )
    async with running_server(config) as server:
        ps = await PubSub.connect(port=server.port, max_queue=1)
        await ps.subscribe("firehose")
        async with await KVClient.connect(port=server.port) as pub:
            payload = b"x" * 65536
            for _ in range(400):
                if not await pub.execute("PUBLISH", "firehose", payload):
                    break
            await eventually(lambda: server.engine.stats.output_limit_disconnects == 1)
            assert await pub.execute("PUBSUB", "NUMSUB", "firehose") == [b"firehose", 0]
        drained = [m async for m in ps]
        assert 0 < len(drained) < 400
        await ps.close()
