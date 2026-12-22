# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from shardnet.kv.resp import ReplyError, SimpleString, encode_command

from .netutil import eventually, raw_client, running_server


async def test_set_get_over_tcp() -> None:
    async with running_server() as server, raw_client(server) as c:
        assert await c.call("SET", "k", "v") == SimpleString(b"OK")
        assert await c.call("GET", "k") == b"v"
        assert await c.call("GET", "nope") is None


async def test_pipelined_commands_reply_in_order() -> None:
    async with running_server() as server, raw_client(server) as c:
        batch = b"".join(encode_command("INCR", "n") for _ in range(500))
        await c.send_raw(batch + encode_command("GET", "n"))
        replies = [await c.read() for _ in range(501)]
        assert replies[:500] == list(range(1, 501))
        assert replies[500] == b"500"


async def test_inline_commands() -> None:
    async with running_server() as server, raw_client(server) as c:
        await c.send_raw(b'SET greeting "hello world"\r\nGET greeting\r\n')
        assert await c.read() == SimpleString(b"OK")
        assert await c.read() == b"hello world"


async def test_errors_keep_the_connection_open() -> None:
    async with running_server() as server, raw_client(server) as c:
        reply = await c.call("NOPE")
        assert isinstance(reply, ReplyError)
        assert await c.call("PING") == SimpleString(b"PONG")


async def test_protocol_error_closes_connection() -> None:
    async with running_server() as server, raw_client(server) as c:
        await c.send_raw(b"*1\r\n:5\r\n")
        reply = await c.read()
        assert reply == ReplyError("ERR Protocol error: expected '$', got ':'")
        assert await c.closed_by_server()


async def test_quit_replies_then_closes() -> None:
    async with running_server() as server, raw_client(server) as c:
        await c.send_raw(encode_command("QUIT") + encode_command("PING"))
        assert await c.read() == SimpleString(b"OK")
        assert await c.closed_by_server()


async def test_disconnect_releases_session() -> None:
    async with running_server() as server:
        async with raw_client(server) as c:
            await c.call("PING")
            assert len(server.engine.sessions) == 1
        await eventually(lambda: not server.engine.sessions)


async def test_large_values_round_trip() -> None:
    async with running_server() as server, raw_client(server) as c:
        big = b"x" * (3 * 1024 * 1024)
        assert await c.call("SET", "big", big) == SimpleString(b"OK")
        assert await c.call("GET", "big") == big


async def test_stop_closes_clients() -> None:
    async with running_server() as server, raw_client(server) as c:
        await c.call("PING")
        await server.stop(drain=1.0)
        assert await c.closed_by_server()
        assert not server.connections


async def test_backpressure_with_unread_replies() -> None:
    async with running_server() as server, raw_client(server) as c:
        await c.call("SET", "k", b"v" * 65536)
        # Ask for ~64 MiB of replies without reading any of them.
        flood = encode_command("GET", "k") * 1000
        c.writer.write(flood)
        conn = next(iter(server.connections))
        await eventually(lambda: conn._reading_paused)
        for _ in range(1000):
            assert await c.read() == b"v" * 65536
        assert await c.call("PING") == SimpleString(b"PONG")
