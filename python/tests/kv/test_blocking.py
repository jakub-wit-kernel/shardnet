# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio

from shardnet.kv.registry import BLOCKED
from shardnet.kv.resp import NULL_ARRAY, ReplyError, encode_command

from .conftest import Harness, ManualClock
from .netutil import raw_client, running_server


class Inbox:
    """A session whose out-of-band replies land in a list."""

    def __init__(self, h: Harness) -> None:
        self.replies: list[object] = []
        self.resumed = 0
        self.session = h.engine.open_session(
            deliver=self.replies.append, resume=self._resume
        )

    def _resume(self) -> None:
        self.resumed += 1


def test_blpop_returns_immediately_when_data_exists(h: Harness) -> None:
    logged: list[list[bytes]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    h("RPUSH", "b", "x", "y")
    assert h("BLPOP", "a", "b", "0") == [b"b", b"x"]
    assert h("BRPOP", "b", "0") == [b"b", b"y"]
    assert logged[-2:] == [[b"LPOP", b"b"], [b"RPOP", b"b"]]


def test_blpop_blocks_until_push(h: Harness) -> None:
    waiter = Inbox(h)
    assert h("BLPOP", "q", "0", session=waiter.session) is BLOCKED
    assert waiter.session.blocked
    assert h("RPUSH", "q", "job1", "job2") == 2
    assert waiter.replies == [[b"q", b"job1"]]
    assert waiter.resumed == 1
    assert not waiter.session.blocked
    assert h("LRANGE", "q", 0, -1) == [b"job2"]


def test_waiters_are_served_in_arrival_order(h: Harness) -> None:
    first, second = Inbox(h), Inbox(h)
    h("BRPOP", "q", "0", session=first.session)
    h("BRPOP", "q", "0", session=second.session)
    h("LPUSH", "q", "a")
    assert first.replies == [[b"q", b"a"]]
    assert second.replies == []
    h("LPUSH", "q", "b", "c")
    assert second.replies == [[b"q", b"b"]]
    assert h("LRANGE", "q", 0, -1) == [b"c"]


def test_multi_key_waiter_is_served_once(h: Harness) -> None:
    waiter = Inbox(h)
    h("BLPOP", "a", "b", "0", session=waiter.session)
    h("RPUSH", "b", "1")
    h("RPUSH", "a", "2")
    assert waiter.replies == [[b"b", b"1"]]
    assert h("LRANGE", "a", 0, -1) == [b"2"]
    assert not h.engine.blocking.waiting


def test_push_inside_transaction_serves_after_exec(h: Harness) -> None:
    waiter = Inbox(h)
    h("BLPOP", "q", "0", session=waiter.session)
    h("MULTI")
    h("RPUSH", "q", "a")
    h("RPUSH", "q", "b")
    assert waiter.replies == []
    h("EXEC")
    assert waiter.replies == [[b"q", b"a"]]


def test_timeout(h: Harness, clock: ManualClock) -> None:
    waiter = Inbox(h)
    h("BLPOP", "q", "1.5", session=waiter.session)
    clock.advance(1499)
    h.engine.blocking.expire_due()
    assert waiter.replies == []
    clock.advance(1)
    h.engine.cron()
    assert waiter.replies == [NULL_ARRAY]
    assert not waiter.session.blocked


def test_blocking_inside_exec_does_not_block(h: Harness) -> None:
    h("MULTI")
    h("BLPOP", "q", "0")
    h("BLMOVE", "q", "d", "LEFT", "LEFT", "0")
    assert h("EXEC") == [NULL_ARRAY, None]


def test_blmove_waits_and_moves(h: Harness) -> None:
    logged: list[list[bytes]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend(cmds))
    waiter = Inbox(h)
    h("BLMOVE", "src", "dst", "RIGHT", "LEFT", "0", session=waiter.session)
    h("RPUSH", "src", "a", "b")
    assert waiter.replies == [b"b"]
    assert h("LRANGE", "dst", 0, -1) == [b"b"]
    assert logged[-1] == [b"LMOVE", b"src", b"dst", b"RIGHT", b"LEFT"]
    assert h("BRPOPLPUSH", "src", "dst", "0") == b"a"
    assert h("LRANGE", "dst", 0, -1) == [b"a", b"b"]


def test_blmove_chain_serves_downstream_waiter(h: Harness) -> None:
    mover, consumer = Inbox(h), Inbox(h)
    h("BLMOVE", "in", "out", "LEFT", "LEFT", "0", session=mover.session)
    h("BLPOP", "out", "0", session=consumer.session)
    h("RPUSH", "in", "x")
    assert mover.replies == [b"x"]
    assert consumer.replies == [[b"out", b"x"]]


def test_wrongtype_and_bad_timeouts(h: Harness) -> None:
    h("SET", "s", "x")
    assert h.err("BLPOP", "s", "0").startswith("WRONGTYPE")
    assert h.err("BLPOP", "q", "-1") == "ERR timeout is negative"
    assert h.err("BLPOP", "q", "abc") == "ERR timeout is not a float or out of range"
    assert h.err("BLMOVE", "q", "d", "UP", "LEFT", "0") == "ERR syntax error"


def test_waiter_survives_wrong_type_write(h: Harness) -> None:
    waiter = Inbox(h)
    h("BLPOP", "q", "0", session=waiter.session)
    h("SET", "q", "string now")
    assert waiter.replies == []
    h("DEL", "q")
    h("RPUSH", "q", "v")
    assert waiter.replies == [[b"q", b"v"]]


def test_disconnect_while_blocked(h: Harness) -> None:
    waiter = Inbox(h)
    h("BLPOP", "q", "0", session=waiter.session)
    h.engine.close_session(waiter.session)
    assert len(h.engine.blocking) == 0
    h("RPUSH", "q", "kept")
    assert h("LLEN", "q") == 1


def test_waiter_in_other_database_is_not_served(h: Harness) -> None:
    waiter = Inbox(h)
    h("SELECT", "3", session=waiter.session)
    h("BLPOP", "q", "0", session=waiter.session)
    h("RPUSH", "q", "db0")
    assert waiter.replies == []
    h("SELECT", "3")
    h("RPUSH", "q", "db3")
    assert waiter.replies == [[b"q", b"db3"]]


async def test_blpop_over_tcp_with_timer() -> None:
    async with running_server() as server, raw_client(server) as c:
        loop = asyncio.get_running_loop()
        start = loop.time()
        assert await c.call("BLPOP", "nothing", "0.2") is None
        assert 0.15 <= loop.time() - start < 2.0


async def test_blocked_client_resumes_pipeline() -> None:
    async with (
        running_server() as server,
        raw_client(server) as c,
        raw_client(server) as pusher,
    ):
        await c.send_raw(encode_command("BLPOP", "q", "5") + encode_command("PING"))
        # Whichever arrives first, BLPOP ends up with the pushed value.
        assert await pusher.call("RPUSH", "q", "hello") == 1
        assert await c.read() == [b"q", b"hello"]
        assert await c.read() == b"PONG"
        error = await c.call("BLPOP", "q", "-1")
        assert isinstance(error, ReplyError)


def test_swapdb_wakes_clients_blocked_on_the_arriving_database(h: Harness) -> None:
    waiter = Inbox(h)
    assert h("BLPOP", "q", "0", session=waiter.session) is BLOCKED
    h.ok("SELECT", "1")
    h.ok("RPUSH", "q", "job")
    h.ok("SWAPDB", "0", "1")
    assert waiter.replies == [[b"q", b"job"]]
    assert not waiter.session.blocked
