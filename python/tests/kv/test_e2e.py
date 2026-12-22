# SPDX-License-Identifier: Apache-2.0
"""End-to-end: the client library against a real server over TCP."""

from __future__ import annotations

import asyncio
import random
from pathlib import Path
from typing import Any

import pytest

from shardnet.kv.client import KVClient
from shardnet.kv.config import KVConfig
from shardnet.kv.engine import Engine
from shardnet.kv.parser import RespParser
from shardnet.kv.resp import ReplyError, RespSet, encode

from .conftest import Harness, ManualClock
from .netutil import TIMEOUT, eventually, running_server


def via_wire(reply: Any, protocol: int) -> Any:
    """``reply`` as a client sees it after encoding and parsing."""
    parser = RespParser()
    parser.feed(encode(reply, protocol))
    return parser.gets()


def random_command(rng: random.Random) -> list[Any]:
    k = rng.choice(["s", "l", "h", "z", "t", "u"])
    n = rng.randrange(6)
    return rng.choice(
        [
            ["SET", k, n, "PX", 100 + n] if n % 2 else ["SET", k, n],
            ["GET", k],
            ["INCRBYFLOAT", k, "1.5"],
            ["APPEND", k, "ab"],
            ["GETRANGE", k, 0, n - 3],
            ["RPUSH", k, n, "x"],
            ["LRANGE", k, 0, -1],
            ["LPOS", k, "x", "RANK", -1],
            ["LINSERT", k, "BEFORE", "x", "y"],
            ["HSET", k, f"f{n}", n],
            ["HGETALL", k],
            ["HINCRBYFLOAT", k, "f1", "0.25"],
            ["SADD", k, n, n + 1],
            ["SMEMBERS", k],
            ["SINTER", k, "u"],
            ["ZADD", k, "GT", "CH", n, f"m{n}"],
            ["ZRANGE", k, "(1", "+inf", "BYSCORE", "WITHSCORES"],
            ["ZRANGE", k, 0, -1, "REV", "WITHSCORES"],
            ["ZPOPMAX", k, 2],
            ["ZRANK", k, f"m{n}", "WITHSCORE"],
            ["TYPE", k],
            ["TTL", k],
            ["EXPIRE", k, n, "GT"],
            ["DEL", k],
            ["COPY", k, "u", "REPLACE"],
            ["MGET", "s", "t", "u"],
            ["EXISTS", "s", "l", "h"],
            ["DBSIZE"],
            ["NOSUCHCOMMAND", k],
        ]
    )


@pytest.mark.parametrize("protocol", [2, 3])
async def test_replies_match_the_engine(clock: ManualClock, protocol: int) -> None:
    """Random traffic through sockets answers exactly as the engine does."""
    served = Engine(KVConfig(port=0), clock=clock, rng=random.Random(1))
    twin = Harness(Engine(clock=clock, rng=random.Random(1)))
    twin.ok("HELLO", protocol)
    rng = random.Random(protocol)
    async with (
        running_server(served.config, served) as server,
        await KVClient.connect(port=server.port, protocol=protocol) as client,
    ):
        for _ in range(40):
            batch = [random_command(rng) for _ in range(rng.randrange(1, 30))]
            if rng.random() < 0.2:
                batch = [["MULTI"], *batch, ["EXEC"]]
            replies = await client.execute_many(batch)
            expected = [via_wire(twin(*argv), protocol) for argv in batch]
            assert replies == expected, batch
            clock.advance(rng.randrange(80))


async def test_watch_conflict_between_clients() -> None:
    async with (
        running_server() as server,
        await KVClient.connect(port=server.port) as a,
        await KVClient.connect(port=server.port) as b,
    ):
        await a.execute("SET", "balance", 10)
        await a.execute("WATCH", "balance")
        await b.execute("INCRBY", "balance", 5)
        replies = await a.execute_many([["MULTI"], ["DECRBY", "balance", 3], ["EXEC"]])
        assert replies[-1] is None
        assert await a.execute("GET", "balance") == b"15"


async def test_blocking_handoff_between_clients() -> None:
    async with (
        running_server() as server,
        await KVClient.connect(port=server.port) as consumer,
        await KVClient.connect(port=server.port) as producer,
    ):
        waiting = asyncio.ensure_future(
            consumer.execute("BLMOVE", "jobs", "taken", "LEFT", "RIGHT", "0")
        )
        await eventually(lambda: len(server.engine.blocking) == 1)
        await producer.execute("RPUSH", "jobs", "job-1", "job-2")
        assert await asyncio.wait_for(waiting, TIMEOUT) == b"job-1"
        assert await producer.execute("LRANGE", "taken", 0, -1) == [b"job-1"]
        assert await consumer.execute("BLPOP", "empty", "0.01") is None


async def test_pipelined_writes_reach_subscribers_in_order() -> None:
    async with running_server() as server:
        sub = await KVClient.connect(port=server.port)
        ps = await sub.pubsub()
        await sub.close()
        await ps.subscribe("log")
        async with await KVClient.connect(port=server.port) as pub:
            pipe = pub.pipeline()
            for i in range(2000):
                pipe.add("RPUSH", "events", i).add("PUBLISH", "log", i)
            replies = await pipe.execute(raise_on_error=True)
        assert replies[-2:] == [2000, 1]
        received = [(await ps.get_message(TIMEOUT)) for _ in range(2000)]
        assert [m.data for m in received if m] == [str(i).encode() for i in range(2000)]
        await ps.close()


@pytest.mark.parametrize("appendonly", [False, True])
async def test_data_survives_a_restart(tmp_path: Path, appendonly: bool) -> None:
    def config() -> KVConfig:
        return KVConfig(port=0, dir=str(tmp_path), appendonly=appendonly)

    async with (
        running_server(config()) as server,
        await KVClient.connect(port=server.port) as c,
    ):
        await c.execute("HSET", "user:1", "name", "ada", "lang", "en")
        await c.execute("ZADD", "scores", 1.5, "ada", 3, "bob")
        await c.execute("SET", "session", "x", "EX", 3600)
        await c.execute("SELECT", 7)
        await c.execute("SADD", "tags", "a", "b")
        if not appendonly:
            await c.execute("BGSAVE")
            await server.engine.persistence.wait_bgsave()
    async with (
        running_server(config()) as server,
        await KVClient.connect(port=server.port, protocol=3) as c,
    ):
        assert await c.execute("HGETALL", "user:1") == {b"name": b"ada", b"lang": b"en"}
        assert await c.execute("ZRANGE", "scores", 0, -1, "WITHSCORES") == [
            [b"ada", 1.5],
            [b"bob", 3.0],
        ]
        assert 0 < await c.execute("TTL", "session") <= 3600
        await c.execute("SELECT", 7)
        tags = await c.execute("SMEMBERS", "tags")
        assert isinstance(tags, RespSet)
        assert sorted(tags) == [b"a", b"b"]


async def test_errors_do_not_break_the_connection() -> None:
    async with (
        running_server() as server,
        await KVClient.connect(port=server.port) as c,
    ):
        await c.execute("SET", "s", "v")
        for argv in (["LPUSH", "s", "x"], ["GET"], ["ZADD", "z", "nan", "m"]):
            with pytest.raises(ReplyError):
                await c.execute(*argv)
        assert await c.execute("GET", "s") == b"v"
