# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.config import KVConfig
from shardnet.kv.engine import Engine
from shardnet.kv.resp import ReplyError, SimpleString, VerbatimString

from .conftest import Harness, ManualClock
from .netutil import eventually, raw_client, running_server


def test_client_id_and_names(h: Harness) -> None:
    assert h("CLIENT", "ID") == h.session.id
    assert h("CLIENT", "GETNAME") is None
    assert h("CLIENT", "SETNAME", "worker-1") == b"OK"
    assert h("CLIENT", "GETNAME") == b"worker-1"
    assert h.err("CLIENT", "SETNAME", "has space") == (
        "ERR Client names cannot contain spaces, newlines or special characters."
    )
    assert h.err("CLIENT", "SETNAME") == (
        "ERR wrong number of arguments for 'client|setname' command"
    )
    assert (
        h.err("CLIENT", "BOGUS") == "ERR unknown subcommand 'BOGUS'. Try CLIENT HELP."
    )


def test_client_list_and_info(h: Harness, clock: ManualClock) -> None:
    other = h.new_session()
    h("CLIENT", "SETNAME", "me")
    clock.advance(3000)
    listing = h("CLIENT", "LIST")
    lines = listing.decode().splitlines()
    assert len(lines) == 2
    mine = next(line for line in lines if f"id={h.session.id} " in line)
    assert "name=me" in mine
    assert "age=3" in mine
    assert "cmd=client" in mine
    assert "resp=2" in mine
    assert h("CLIENT", "LIST", "ID", str(other.id)).count(b"\n") == 1
    assert h("CLIENT", "LIST", "TYPE", "pubsub") == b""
    info = h("CLIENT", "INFO")
    assert info.startswith(f"id={h.session.id} ".encode())
    h.session.protocol = 3
    assert isinstance(h("CLIENT", "INFO"), VerbatimString)
    assert h.err("CLIENT", "LIST", "BOGUS") == "ERR syntax error"


def test_client_kill_filters(h: Harness) -> None:
    victims = [h.engine.open_session(addr=f"10.0.0.{i}:1000") for i in range(3)]
    assert h("CLIENT", "KILL", "ID", str(victims[0].id)) == 1
    assert victims[0].closing
    assert h("CLIENT", "KILL", "ADDR", "10.0.0.1:1000") == 1
    assert h("CLIENT", "KILL", "10.0.0.2:1000") == b"OK"
    assert h.err("CLIENT", "KILL", "10.9.9.9:1") == "ERR No such client"
    assert h("CLIENT", "KILL", "ID", str(h.session.id)) == 0
    assert h("CLIENT", "KILL", "ID", str(h.session.id), "SKIPME", "no") == 1
    assert h.session.close_after_reply
    assert h.err("CLIENT", "KILL", "ID", "1", "SKIPME") == "ERR syntax error"
    assert h.err("CLIENT", "KILL", "FOO", "bar") == "ERR syntax error"
    assert h.err("CLIENT", "KILL", "TYPE", "weird") == "ERR Unknown client type 'weird'"


@pytest.fixture
def engine_with_timeout(clock: ManualClock) -> Harness:
    return Harness(Engine(KVConfig(timeout=5.0), clock=clock))


def test_idle_clients_are_closed_by_cron(
    engine_with_timeout: Harness, clock: ManualClock
) -> None:
    h = engine_with_timeout
    busy = h.new_session()
    clock.advance(4000)
    h("PING", session=busy)
    clock.advance(2000)
    h.engine.cron()
    assert h.session.closing
    assert not busy.closing


async def test_maxclients_rejects_extra_connections() -> None:
    cfg = KVConfig(host="127.0.0.1", port=0, maxclients=2)
    async with (
        running_server(cfg) as server,
        raw_client(server) as a,
        raw_client(server) as b,
    ):
        assert await a.call("PING") == SimpleString(b"PONG")
        assert await b.call("PING") == SimpleString(b"PONG")
        async with raw_client(server) as c:
            assert await c.read() == ReplyError("ERR max number of clients reached")
            assert await c.closed_by_server()
        assert server.engine.stats.connections_rejected == 1


async def test_client_kill_over_tcp() -> None:
    async with (
        running_server() as server,
        raw_client(server) as a,
        raw_client(server) as b,
    ):
        b_id = await b.call("CLIENT", "ID")
        assert await a.call("CLIENT", "KILL", "ID", b_id) == 1
        assert await b.closed_by_server()
        await eventually(lambda: len(server.connections) == 1)
