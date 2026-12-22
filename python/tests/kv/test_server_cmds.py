# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from pathlib import Path

import pytest

from shardnet.kv.config import KVConfig, apply_params, format_param, param_names
from shardnet.kv.registry import NO_REPLY
from shardnet.kv.resp import RespSet, SimpleString, VerbatimString

from .conftest import Harness, ManualClock


def info_fields(text: bytes) -> dict[str, str]:
    out = {}
    for line in text.decode().split("\r\n"):
        if line and not line.startswith("#"):
            key, _, value = line.partition(":")
            out[key] = value
    return out


def test_info_default_sections(h: Harness, clock: ManualClock) -> None:
    h("SET", "a", "1", "EX", "100")
    h("SET", "b", "2")
    h("GET", "a")
    h("GET", "missing")
    clock.advance(5000)
    text = h("INFO")
    assert b"# Server" in text
    assert b"# Commandstats" not in text
    fields = info_fields(text)
    assert fields["redis_version"] == "7.2.0"
    assert fields["uptime_in_seconds"] == "5"
    assert fields["connected_clients"] == "1"
    assert fields["keyspace_hits"] == "1"
    assert fields["keyspace_misses"] == "1"
    assert fields["db0"] == "keys=2,expires=1,avg_ttl=95000"
    assert int(fields["used_memory"]) > 0


def test_info_specific_and_all_sections(h: Harness) -> None:
    h("PING")
    memory = h("INFO", "memory")
    assert memory.startswith(b"# Memory\r\n")
    assert b"# Server" not in memory
    stats = info_fields(h("INFO", "commandstats"))
    assert stats["cmdstat_ping"].startswith("calls=1,usec=")
    assert b"# Commandstats" in h("INFO", "all")
    assert h("INFO", "nonsense") == b""
    h.session.protocol = 3
    assert isinstance(h("INFO"), VerbatimString)


def test_config_get_patterns(h: Harness) -> None:
    assert h("CONFIG", "GET", "maxmemory") == {b"maxmemory": b"0"}
    reply = h("CONFIG", "GET", "maxmemory*", "hz")
    assert set(reply) == {
        b"maxmemory",
        b"maxmemory-policy",
        b"maxmemory-samples",
        b"hz",
    }
    assert h("CONFIG", "GET", "bind") == {b"bind": b"127.0.0.1"}
    assert h("CONFIG", "GET", "nothing-matches") == {}


def test_config_set(h: Harness) -> None:
    assert (
        h("CONFIG", "SET", "maxmemory", "10mb", "maxmemory-policy", "allkeys-lru")
        == b"OK"
    )
    assert h.engine.config.maxmemory == 10 * 1024 * 1024
    assert h.engine.config.maxmemory_policy == "allkeys-lru"
    assert h("CONFIG", "GET", "maxmemory") == {b"maxmemory": b"10485760"}
    assert h("CONFIG", "SET", "timeout", "30") == b"OK"
    assert h("CONFIG", "GET", "timeout") == {b"timeout": b"30"}


@pytest.mark.parametrize(
    ("args", "error"),
    [
        (
            ("nope", "1"),
            "ERR Unknown option or number of arguments for CONFIG SET - 'nope'",
        ),
        (
            ("port", "1"),
            "ERR CONFIG SET failed (possibly related to argument 'port') - can't set "
            "immutable config",
        ),
        (
            ("hz", "x"),
            "ERR CONFIG SET failed (possibly related to argument 'hz') - argument "
            "couldn't be parsed into an integer",
        ),
        (
            ("hz", "0"),
            "ERR CONFIG SET failed (possibly related to argument 'hz') - hz must be "
            "between 1 and 500",
        ),
        (
            ("maxmemory-policy", "lfu"),
            "ERR CONFIG SET failed (possibly related to argument 'maxmemory-policy') - "
            "argument must be one of noeviction, allkeys-lru, volatile-lru, "
            "allkeys-random, volatile-random, volatile-ttl",
        ),
    ],
)
def test_config_set_errors(h: Harness, args: tuple[str, ...], error: str) -> None:
    assert h.err("CONFIG", "SET", *args) == error


def test_config_set_is_atomic(h: Harness) -> None:
    assert h.err("CONFIG", "SET", "hz", "20", "maxmemory-samples", "0").startswith(
        "ERR CONFIG SET failed"
    )
    assert h.engine.config.hz == 10


def test_config_set_output_limits_and_maxmemory_evicts(h: Harness) -> None:
    h("CONFIG", "SET", "client-output-buffer-limit", "pubsub 1mb 0 0")
    assert h.engine.config.output_limits["pubsub"].hard == 1024 * 1024
    h("CONFIG", "SET", "maxmemory-policy", "allkeys-random")
    for i in range(20):
        h("SET", f"k{i}", "x" * 500)
    h("CONFIG", "SET", "maxmemory", str(h.engine.keyspace.used_memory // 2))
    assert h("DBSIZE") < 20


def test_config_misc_subcommands(h: Harness) -> None:
    h("PING")
    assert h("CONFIG", "RESETSTAT") == b"OK"
    assert h.engine.stats.commands_processed == 0
    assert (
        h.err("CONFIG", "GET")
        == "ERR wrong number of arguments for 'config|get' command"
    )
    assert h.err("CONFIG", "SET", "hz") == (
        "ERR wrong number of arguments for 'config|set' command"
    )
    assert (
        h.err("CONFIG", "REWRITE")
        == "ERR unknown subcommand 'REWRITE'. Try CONFIG HELP."
    )


def test_param_helpers() -> None:
    cfg = KVConfig()
    names = param_names()
    assert names["maxmemory-policy"] == "maxmemory_policy"
    assert "output-limits" not in names
    assert format_param(cfg, "timeout") == "0"
    assert apply_params(cfg, [("timeout", "1.5")]) == ["timeout"]
    assert format_param(cfg, "timeout") == "1.5"


def test_command_introspection(h: Harness) -> None:
    count = h("COMMAND", "COUNT")
    assert count > 100
    assert len(h("COMMAND")) == count
    get_info, missing = h("COMMAND", "INFO", "get", "nosuch")
    assert missing is None
    assert get_info[:2] == [b"get", 2]
    assert get_info[2] == RespSet([SimpleString(b"fast"), SimpleString(b"readonly")])
    assert get_info[3:6] == [1, 1, 1]
    mset = h("COMMAND", "INFO", "mset")[0]
    assert mset[1] == -3
    assert mset[3:6] == [1, -1, 2]
    auth = h("COMMAND", "INFO", "auth")[0]
    assert SimpleString(b"no_auth") in auth[2]
    assert b"zadd" in h("COMMAND", "LIST")
    assert h("COMMAND", "DOCS") == {}
    assert (
        h.err("COMMAND", "BOGUS") == "ERR unknown subcommand 'BOGUS'. Try COMMAND HELP."
    )


def test_time(h: Harness, clock: ManualClock) -> None:
    clock.ms = 1_700_000_000_123
    assert h("TIME") == [b"1700000000", b"123000"]


def test_reset(h: Harness) -> None:
    h("SELECT", "4")
    h("HELLO", "3")
    h("CLIENT", "SETNAME", "x")
    h("WATCH", "k")
    h("SUBSCRIBE", "c")
    h("MULTI")
    assert h("RESET") == SimpleString(b"RESET")
    s = h.session
    assert (s.db_index, s.protocol, s.name, s.multi) == (0, 2, b"", None)
    assert not s.watched
    assert not s.channels


def test_shutdown_needs_a_server(h: Harness) -> None:
    assert h.err("SHUTDOWN") == "ERR SHUTDOWN is not available in this process"
    assert h.err("SHUTDOWN", "SAVE", "NOSAVE") == "ERR syntax error"
    assert h.err("SHUTDOWN", "LATER") == "ERR syntax error"


@pytest.mark.parametrize(
    ("args", "save_points", "saved"),
    [
        ((), "", False),
        ((), "60 1", True),
        (("NOSAVE",), "60 1", False),
        (("SAVE", "NOW"), "", True),
    ],
)
def test_shutdown(
    h: Harness, tmp_path: Path, args: tuple[str, ...], save_points: str, saved: bool
) -> None:
    calls: list[int] = []
    h.engine.shutdown_hook = lambda: calls.append(1)
    h.engine.config.dir = str(tmp_path)
    h.ok("CONFIG", "SET", "save", save_points)
    h.ok("SET", "k", "v")
    assert h("SHUTDOWN", *args) is NO_REPLY
    assert calls == [1]
    assert h.session.close_after_reply
    assert h.engine.persistence.snapshot_path.exists() == saved
    assert h.engine.persistence.final_save is False


def test_shutdown_refused_when_the_save_fails(h: Harness, tmp_path: Path) -> None:
    h.engine.shutdown_hook = lambda: None
    h.engine.config.dir = str(tmp_path / "missing")
    assert h.err("SHUTDOWN", "SAVE") == "ERR Errors trying to SHUTDOWN. Check logs."
    assert h("SHUTDOWN", "SAVE", "FORCE") is NO_REPLY
