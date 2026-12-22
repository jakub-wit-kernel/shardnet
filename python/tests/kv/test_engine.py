# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.kv.config import KVConfig
from shardnet.kv.engine import Engine
from shardnet.kv.registry import COMMANDS, command
from shardnet.kv.resp import SimpleString

from .conftest import Harness


def test_ping_and_echo(h: Harness) -> None:
    assert h("PING") == SimpleString(b"PONG")
    assert isinstance(h("PING"), SimpleString)
    assert h("ping", "hi") == b"hi"
    assert h("ECHO", "x") == b"x"
    assert h.err("PING", "a", "b") == "ERR wrong number of arguments for 'ping' command"


def test_unknown_command_lists_arguments(h: Harness) -> None:
    assert h.err("NOPE", "a", "b") == (
        "ERR unknown command 'NOPE', with args beginning with: 'a' 'b' "
    )
    assert h.err("NOPE") == "ERR unknown command 'NOPE', with args beginning with: "
    long = h.err("NOPE", "x" * 300, "y")
    assert long.endswith("x' ")
    assert "'y'" not in long


def test_arity_is_checked(h: Harness) -> None:
    assert h.err("ECHO") == "ERR wrong number of arguments for 'echo' command"
    assert h.err("ECHO", "a", "b") == "ERR wrong number of arguments for 'echo' command"


def test_select(h: Harness) -> None:
    assert h("SELECT", "15") == b"OK"
    assert h.session.db_index == 15
    assert h.err("SELECT", "16") == "ERR DB index is out of range"
    assert h.err("SELECT", "-1") == "ERR DB index is out of range"
    assert h.err("SELECT", "x") == "ERR value is not an integer or out of range"


def test_quit_marks_session(h: Harness) -> None:
    assert h("QUIT") == b"OK"
    assert h.session.close_after_reply


def test_stats_are_counted(h: Harness) -> None:
    h("PING")
    h("ECHO")
    stats = h.engine.stats
    assert stats.commands_processed == 1
    assert stats.errors == 1
    assert stats.per_command["ping"].calls == 1


def test_registry_rejects_bad_registrations() -> None:
    with pytest.raises(ValueError, match="unknown command flags"):
        command("bogus", 1, "sparkly")
    with pytest.raises(ValueError, match="registered twice"):
        command("ping", 1)(lambda s, argv: None)


def test_key_spec_positions() -> None:
    spec = COMMANDS[b"select"]
    assert spec.keys([b"select", b"1"]) == []
    assert not spec.is_write


def test_sessions_get_unique_ids(engine: Engine) -> None:
    a, b = engine.open_session(), engine.open_session()
    assert b.id == a.id + 1
    assert set(engine.sessions) == {a.id, b.id}
    engine.close_session(a)
    assert a.closing
    assert set(engine.sessions) == {b.id}


def test_config_validation() -> None:
    with pytest.raises(ValueError, match="databases"):
        KVConfig(databases=0)
    with pytest.raises(ValueError, match="hz"):
        KVConfig(hz=0)
