# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.config import KVConfig
from shardnet.kv.engine import Engine
from shardnet.kv.resp import ReplyError, SimpleString, encode_command

from .conftest import Harness
from .netutil import raw_client, running_server

NOAUTH = "NOAUTH Authentication required."
WRONGPASS = "WRONGPASS invalid username-password pair or user is disabled."


@pytest.fixture
def config() -> KVConfig:
    return KVConfig(requirepass="s3cret")


@pytest.fixture
def engine_no_pass() -> Harness:
    return Harness(Engine(KVConfig()))


def test_commands_need_auth(h: Harness) -> None:
    assert h.err("GET", "k") == NOAUTH
    assert h.err("PING") == NOAUTH
    assert h.err("AUTH", "wrong") == WRONGPASS
    assert h.err("AUTH", "bob", "s3cret") == WRONGPASS
    assert h("AUTH", "s3cret") == b"OK"
    assert h("PING") == b"PONG"
    other = h.new_session()
    assert h("AUTH", "default", "s3cret", session=other) == b"OK"
    assert h.err("AUTH", "a", "b", "c") == "ERR syntax error"


def test_unknown_command_reported_before_noauth(h: Harness) -> None:
    assert h.err("BOGUS").startswith("ERR unknown command")


def test_hello_requires_auth_unless_given(h: Harness) -> None:
    assert h.err("HELLO", "3").startswith("NOAUTH HELLO must be called")
    assert h.err("HELLO", "3", "AUTH", "default", "nope") == WRONGPASS
    assert h.session.protocol == 2
    reply = h("HELLO", "3", "AUTH", "default", "s3cret", "SETNAME", "app")
    assert reply[b"proto"] == 3
    assert h.session.protocol == 3
    assert h.session.name == b"app"


def test_auth_without_requirepass(engine_no_pass: Harness) -> None:
    h = engine_no_pass
    assert h.err("AUTH", "x").startswith(
        "ERR AUTH <password> called without any password configured"
    )
    assert h.err("AUTH", "default", "x") == WRONGPASS


def test_hello_switches_protocol(engine_no_pass: Harness) -> None:
    h = engine_no_pass
    reply = h("HELLO")
    assert reply[b"proto"] == 2
    assert reply[b"id"] == h.session.id
    assert reply[b"mode"] == b"standalone"
    assert h("HELLO", "3")[b"proto"] == 3
    assert h.session.protocol == 3
    assert h("HELLO", "2")[b"proto"] == 2
    assert h.err("HELLO", "4") == "NOPROTO unsupported protocol version"
    assert (
        h.err("HELLO", "x") == "ERR Protocol version is not an integer or out of range"
    )
    assert h.err("HELLO", "3", "BOGUS") == "ERR Syntax error in HELLO option 'BOGUS'"
    assert h.err("HELLO", "3", "SETNAME", "bad name") == (
        "ERR Client names cannot contain spaces, newlines or special characters."
    )
    assert h.session.protocol == 2


async def test_hello_reply_uses_new_protocol_on_the_wire() -> None:
    async with running_server() as server, raw_client(server) as c:
        await c.send_raw(encode_command("HELLO", "3"))
        data = await c.reader.read(1)
        assert data == b"%"
        c.parser.feed(data)
        reply = await c.read()
        assert reply[b"proto"] == 3
        assert await c.call("ZADD", "z", "1.5", "m") == 1
        assert await c.call("ZSCORE", "z", "m") == 1.5


async def test_unauthenticated_clients_get_small_limits() -> None:
    cfg = KVConfig(host="127.0.0.1", port=0, requirepass="pw")
    async with running_server(cfg) as server:
        async with raw_client(server) as c:
            await c.send_raw(b"*11\r\n")
            reply = await c.read()
            assert reply == ReplyError("ERR Protocol error: invalid multibulk length")
            assert await c.closed_by_server()
        async with raw_client(server) as c:
            await c.send_raw(b"*2\r\n$4\r\nAUTH\r\n$100000\r\n")
            reply = await c.read()
            assert reply == ReplyError("ERR Protocol error: invalid bulk length")
        async with raw_client(server) as c:
            assert await c.call("AUTH", "pw") == SimpleString(b"OK")
            big = b"x" * 100_000
            assert await c.call("SET", "k", big) == SimpleString(b"OK")
            assert await c.call("MSET", *(["a", "b"] * 20)) == SimpleString(b"OK")
