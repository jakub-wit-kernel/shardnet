# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from shardnet.kv.resp import NULL_ARRAY, ReplyError, SimpleString

from .conftest import Harness, ManualClock
from .netutil import raw_client, running_server


def test_multi_exec_runs_queued_commands(h: Harness) -> None:
    assert h("MULTI") == b"OK"
    assert h("SET", "a", "1") == SimpleString(b"QUEUED")
    assert h("INCR", "a") == b"QUEUED"
    assert h("GET", "a") == b"QUEUED"
    assert h("GET", "a") == b"QUEUED"
    assert h.session.db.get(b"a", bytes) is None
    assert h("EXEC") == [b"OK", 2, b"2", b"2"]
    assert h.session.multi is None


def test_runtime_errors_do_not_abort(h: Harness) -> None:
    h("SET", "s", "text")
    h("MULTI")
    h("INCR", "s")
    h("SET", "after", "yes")
    replies = h("EXEC")
    assert replies[0] == ReplyError("ERR value is not an integer or out of range")
    assert replies[1] == b"OK"
    assert h("GET", "after") == b"yes"


def test_queueing_errors_abort_with_execabort(h: Harness) -> None:
    h("MULTI")
    h("SET", "a", "1")
    assert h.err("NOSUCHCMD").startswith("ERR unknown command")
    assert h.err("GET") == "ERR wrong number of arguments for 'get' command"
    assert h.err("EXEC") == (
        "EXECABORT Transaction discarded because of previous errors."
    )
    assert h("GET", "a") is None
    assert h.session.multi is None


def test_discard_and_misuse(h: Harness) -> None:
    assert h.err("EXEC") == "ERR EXEC without MULTI"
    assert h.err("DISCARD") == "ERR DISCARD without MULTI"
    h("MULTI")
    assert h.err("MULTI") == "ERR MULTI calls can not be nested"
    h("SET", "a", "1")
    assert h("DISCARD") == b"OK"
    assert h("GET", "a") is None
    h("MULTI")
    assert h.err("WATCH", "x") == "ERR WATCH inside MULTI is not allowed"
    assert h.err("SUBSCRIBE", "c") == "ERR Command not allowed inside a transaction"
    assert h.err("EXEC").startswith("EXECABORT")


def test_watch_detects_concurrent_modification(h: Harness) -> None:
    other = h.new_session()
    h("SET", "balance", "100")
    assert h("WATCH", "balance") == b"OK"
    h("INCRBY", "balance", "5", session=other)
    h("MULTI")
    h("DECRBY", "balance", "30")
    assert h("EXEC") is NULL_ARRAY
    assert h("GET", "balance") == b"105"


def test_watch_without_interference_succeeds(h: Harness) -> None:
    other = h.new_session()
    h("SET", "balance", "100")
    h("WATCH", "balance", "unrelated")
    h("SET", "elsewhere", "x", session=other)
    h("SELECT", "1", session=other)
    h("SET", "balance", "other db", session=other)
    h("MULTI")
    h("DECRBY", "balance", "30")
    assert h("EXEC") == [70]


def test_own_writes_before_multi_also_invalidate(h: Harness) -> None:
    h("WATCH", "k")
    h("SET", "k", "v")
    h("MULTI")
    h("GET", "k")
    assert h("EXEC") is NULL_ARRAY


def test_unwatch_and_exec_clear_watches(h: Harness) -> None:
    other = h.new_session()
    h("WATCH", "k")
    assert h("UNWATCH") == b"OK"
    h("SET", "k", "v", session=other)
    h("MULTI")
    assert h("EXEC") == []
    assert not h.engine.watchers
    h("WATCH", "k")
    h("MULTI")
    h("EXEC")
    h("SET", "k", "again", session=other)
    h("MULTI")
    assert h("EXEC") == []


def test_watched_key_expiring_fails_exec(h: Harness, clock: ManualClock) -> None:
    h("SET", "k", "v", "PX", "100")
    h("WATCH", "k")
    clock.advance(200)
    h("MULTI")
    h("SET", "x", "1")
    assert h("EXEC") is NULL_ARRAY
    assert h("GET", "x") is None


def test_flush_invalidates_watches(h: Harness) -> None:
    other = h.new_session()
    h("SET", "k", "v")
    h("WATCH", "k")
    h("FLUSHALL", session=other)
    h("MULTI")
    assert h("EXEC") is NULL_ARRAY


def test_transaction_propagates_inside_multi_exec(h: Harness) -> None:
    logged: list[tuple[int, list[bytes]]] = []
    h.engine.propagators.append(lambda db, cmds: logged.extend((db, c) for c in cmds))
    h("MULTI")
    h("SET", "a", "1")
    h("GET", "a")
    h("SELECT", "2")
    h("INCR", "n")
    h("EXEC")
    assert logged == [
        (0, [b"MULTI"]),
        (0, [b"SET", b"a", b"1"]),
        (2, [b"INCR", b"n"]),
        (2, [b"EXEC"]),
    ]
    logged.clear()
    h("MULTI")
    h("GET", "a")
    h("EXEC")
    assert logged == []


def test_closing_session_releases_watches(h: Harness) -> None:
    other = h.new_session()
    h("WATCH", "k", session=other)
    h.engine.close_session(other)
    assert not h.engine.watchers


async def test_transaction_over_tcp() -> None:
    async with running_server() as server, raw_client(server) as c:
        assert await c.call("MULTI") == b"OK"
        assert await c.call("SET", "k", "v") == b"QUEUED"
        assert await c.call("GET", "k") == b"QUEUED"
        assert await c.call("EXEC") == [b"OK", b"v"]
        await c.call("WATCH", "k")
        async with raw_client(server) as other:
            await other.call("SET", "k", "changed")
        await c.call("MULTI")
        await c.call("GET", "k")
        await c.send("EXEC")
        raw = await c.reader.readexactly(5)
        assert raw == b"*-1\r\n"
