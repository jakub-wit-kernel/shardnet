# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import random
from pathlib import Path

import pytest

from shardnet.kv import persistence
from shardnet.kv.config import KVConfig
from shardnet.kv.db import Keyspace
from shardnet.kv.engine import Engine
from shardnet.kv.snapshot import load_snapshot

from .conftest import Harness, ManualClock, keyspace_state


@pytest.fixture
def config(tmp_path: Path) -> KVConfig:
    return KVConfig(dir=str(tmp_path))


def reload(engine: Engine, clock: ManualClock) -> Keyspace:
    ks = Keyspace(clock=clock, rng=random.Random(3))
    load_snapshot(engine.persistence.snapshot_path, ks)
    return ks


def files_in(directory: str) -> list[Path]:
    return list(Path(directory).iterdir())


def info_value(h: Harness, field: str) -> str:
    for line in h("INFO", "persistence").decode().split("\r\n"):
        if line.startswith(field + ":"):
            return line.split(":", 1)[1]
    raise AssertionError(f"{field} missing from INFO")


def test_save_and_lastsave(h: Harness, clock: ManualClock) -> None:
    h.ok("SET", "a", "1")
    h.ok("SET", "b", "2")
    assert info_value(h, "rdb_changes_since_last_save") == "2"
    h.engine.persistence.lastsave = 0
    assert h("SAVE") == b"OK"
    assert h("LASTSAVE") > 0
    assert info_value(h, "rdb_changes_since_last_save") == "0"
    assert info_value(h, "rdb_saves") == "1"
    assert keyspace_state(reload(h.engine, clock)) == keyspace_state(h.engine.keyspace)


def test_save_failure_is_reported(tmp_path: Path, clock: ManualClock) -> None:
    engine = Engine(KVConfig(dir=str(tmp_path / "missing")), clock=clock)
    h = Harness(engine)
    assert h.err("SAVE") == "ERR Failed to save the snapshot; see the server log"


def test_save_is_refused_inside_multi(h: Harness) -> None:
    h.ok("MULTI")
    assert h.err("SAVE") == "ERR Command not allowed inside a transaction"


def test_bgsave_needs_an_event_loop(h: Harness) -> None:
    assert h.err("BGSAVE") == "ERR Background saves need a running event loop"
    assert h.err("BGSAVE", "NOW") == "ERR syntax error"


def test_snapshot_config_validation(h: Harness) -> None:
    assert h.err("CONFIG", "SET", "dbfilename", "a/b").endswith(
        "dbfilename can't be a path, just a filename"
    )
    assert h.err("CONFIG", "SET", "dir", "elsewhere").endswith(
        "can't set immutable config"
    )
    assert h.err("CONFIG", "SET", "save", "10").endswith(
        "save expects pairs of <seconds> <changes>"
    )
    assert h.err("CONFIG", "SET", "save", "10 0").endswith(
        "save points must be positive"
    )
    assert h.ok("CONFIG", "SET", "save", "3600 1 60 1000") == b"OK"
    assert h.engine.config.save_points == [(3600, 1), (60, 1000)]


def test_load_at_startup(config: KVConfig, clock: ManualClock) -> None:
    first = Engine(config, clock=clock)
    assert first.persistence.load() is None
    Harness(first).ok("SET", "k", "v")
    first.persistence.save()
    second = Engine(config, clock=clock)
    result = second.persistence.load()
    assert result is not None
    assert result.keys == 1
    assert second.persistence.changes_since_save == 0
    assert Harness(second)("GET", "k") == b"v"


async def test_bgsave(h: Harness, clock: ManualClock) -> None:
    for i in range(1000):
        h.ok("SET", f"k{i}", i)
    assert h("BGSAVE") == b"Background saving started"
    assert h.err("BGSAVE") == "ERR Background save already in progress"
    assert h.err("SAVE") == "ERR Background save already in progress"
    assert info_value(h, "rdb_bgsave_in_progress") == "1"
    await h.engine.persistence.wait_bgsave()
    assert info_value(h, "rdb_bgsave_in_progress") == "0"
    assert info_value(h, "rdb_last_bgsave_status") == "ok"
    assert h.engine.persistence.changes_since_save == 0
    assert reload(h.engine, clock).key_count() == 1000


async def test_bgsave_failure(tmp_path: Path, clock: ManualClock) -> None:
    engine = Engine(KVConfig(dir=str(tmp_path / "missing")), clock=clock)
    h = Harness(engine)
    assert h.err("BGSAVE", "SCHEDULE").startswith("ERR Background save failed")
    assert info_value(h, "rdb_last_bgsave_status") == "err"


def random_command(rng: random.Random) -> list[object]:
    k = f"k{rng.randrange(40)}"
    k2 = f"k{rng.randrange(40)}"
    n = rng.randrange(5)
    return rng.choice(
        [
            ["SET", k, n],
            ["APPEND", k, "x"],
            ["INCR", k],
            ["SETRANGE", k, 2, "zz"],
            ["DEL", k],
            ["GETDEL", k],
            ["RPUSH", k, n, n + 1],
            ["LPOP", k],
            ["LSET", k, 0, "new"],
            ["LTRIM", k, 1, -1],
            ["LMOVE", k, k2, "LEFT", "RIGHT"],
            ["HSET", k, f"f{n}", n],
            ["HDEL", k, f"f{n}"],
            ["HINCRBY", k, "f0", 2],
            ["SADD", k, n],
            ["SREM", k, n],
            ["SPOP", k],
            ["SMOVE", k, k2, n],
            ["SINTERSTORE", k, k, k2],
            ["ZADD", k, n, f"m{n}"],
            ["ZINCRBY", k, 1, f"m{n}"],
            ["ZPOPMIN", k],
            ["ZREMRANGEBYRANK", k, 0, 0],
            ["EXPIRE", k, 100 + n],
            ["PERSIST", k],
            ["RENAME", k, k2],
            ["COPY", k, k2, "REPLACE"],
            ["SELECT", rng.randrange(3)],
            ["MOVE", k, rng.randrange(3)],
            ["SWAPDB", 0, 1] if rng.random() < 0.1 else ["DBSIZE"],
            ["FLUSHDB"] if rng.random() < 0.05 else ["PING"],
        ]
    )


@pytest.mark.parametrize("seed", range(4))
async def test_bgsave_is_a_point_in_time(
    h: Harness, clock: ManualClock, monkeypatch: pytest.MonkeyPatch, seed: int
) -> None:
    monkeypatch.setattr(persistence, "BGSAVE_CHUNK_KEYS", 3)
    rng = random.Random(seed)
    for _ in range(600):
        h(*random_command(rng))
    expected = keyspace_state(h.engine.keyspace)
    h.ok("BGSAVE")
    (job,) = h.engine.persistence.jobs
    while h.engine.persistence.bgsave_in_progress:
        for _ in range(5):
            h(*random_command(rng))
        await asyncio.sleep(0)
    assert job.keys_preserved > 0
    assert keyspace_state(reload(h.engine, clock)) == expected


async def test_save_points_trigger_bgsave(h: Harness, clock: ManualClock) -> None:
    h.ok("CONFIG", "SET", "save", "60 3")
    p = h.engine.persistence
    h.ok("MSET", "a", 1, "b", 2)
    p.lastsave -= 120
    h.engine.cron()
    assert not p.bgsave_in_progress
    h.ok("SET", "c", 3)
    h.engine.cron()
    assert p.bgsave_in_progress
    await p.wait_bgsave()
    assert reload(h.engine, clock).key_count() == 3


async def test_shutdown_saves_when_configured(h: Harness, clock: ManualClock) -> None:
    h.ok("SET", "a", "1")
    await h.engine.persistence.shutdown()
    assert not h.engine.persistence.snapshot_path.exists()
    h.ok("CONFIG", "SET", "save", "900 1")
    await h.engine.persistence.shutdown()
    assert reload(h.engine, clock).key_count() == 1


async def test_shutdown_abandons_a_running_bgsave(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(persistence, "BGSAVE_CHUNK_KEYS", 1)
    for i in range(50):
        h.ok("SET", f"k{i}", i)
    h.ok("BGSAVE")
    await h.engine.persistence.shutdown()
    assert not h.engine.persistence.bgsave_in_progress
    assert info_value(h, "rdb_last_bgsave_status") == "err"
    assert not files_in(h.engine.config.dir)
