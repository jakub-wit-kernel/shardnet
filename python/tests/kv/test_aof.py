# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import errno
import os
import random
import time
from pathlib import Path
from typing import Any

import pytest

from shardnet.kv import persistence
from shardnet.kv.aof import AofError, AofWriter
from shardnet.kv.config import KVConfig
from shardnet.kv.engine import Engine
from shardnet.kv.parser import RespParser
from shardnet.kv.resp import encode_command

from .conftest import Harness, ManualClock, keyspace_state
from .test_persistence import random_command


@pytest.fixture
def config(tmp_path: Path) -> KVConfig:
    return KVConfig(dir=str(tmp_path), appendonly=True)


@pytest.fixture
def engine(config: KVConfig, clock: ManualClock) -> Engine:
    engine = Engine(config, clock=clock, rng=random.Random(1))
    engine.persistence.start()
    return engine


def restart(engine: Engine, clock: ManualClock) -> Engine:
    """A new engine over the same files, as after a crash."""
    engine.persistence.flush_aof()
    fresh = Engine(engine.config, clock=clock, rng=random.Random(2))
    fresh.persistence.start()
    return fresh


def logged(path: Path) -> list[list[bytes]]:
    parser = RespParser(requests=True)
    parser.feed(path.read_bytes())
    return list(parser)


def as_bytes(*args: Any) -> list[bytes]:
    return [a if isinstance(a, bytes) else str(a).encode() for a in args]


def test_writes_are_logged_reads_are_not(h: Harness) -> None:
    path = h.engine.persistence.aof_path
    assert path.read_bytes() == b""
    h.ok("SET", "k", "v")
    h.ok("GET", "k")
    h.ok("SET", "k", "w", "NX")
    h.ok("DEL", "missing")
    h.engine.before_reply()
    assert logged(path) == [as_bytes("SELECT", 0), as_bytes("SET", "k", "v")]


def test_logged_form_is_deterministic(h: Harness, clock: ManualClock) -> None:
    now = clock.ms
    h.ok("SET", "a", "1", "EX", "10")
    h.ok("EXPIRE", "a", "20")
    h.ok("SELECT", "2")
    h.ok("RPUSH", "l", "x", "y")
    h.ok("MULTI")
    h.ok("LPOP", "l")
    h.ok("SELECT", "3")
    h.ok("SET", "b", "2")
    h.ok("EXEC")
    h.engine.before_reply()
    assert logged(h.engine.persistence.aof_path) == [
        as_bytes("SELECT", 0),
        as_bytes("SET", "a", "1", "PXAT", now + 10_000),
        as_bytes("PEXPIREAT", "a", now + 20_000),
        as_bytes("SELECT", 2),
        as_bytes("RPUSH", "l", "x", "y"),
        as_bytes("MULTI"),
        as_bytes("LPOP", "l"),
        as_bytes("SELECT", 3),
        as_bytes("SET", "b", "2"),
        as_bytes("EXEC"),
    ]


def test_active_expiry_logs_deletes(h: Harness, clock: ManualClock) -> None:
    h.ok("SET", "a", "1", "PX", "5")
    clock.advance(10)
    h.engine.cron()
    assert logged(h.engine.persistence.aof_path)[-1] == as_bytes("DEL", "a")


@pytest.mark.parametrize("seed", range(3))
def test_replay_rebuilds_the_dataset(h: Harness, clock: ManualClock, seed: int) -> None:
    rng = random.Random(seed)
    for _ in range(500):
        h(*random_command(rng))
        clock.advance(rng.randrange(50))
    h.ok("SET", "with-ttl", "v", "EX", "1000")
    h.ok("SADD", "s", *range(100))
    h.ok("SPOP", "s", "10")
    fresh = restart(h.engine, clock)
    assert keyspace_state(fresh.keyspace) == keyspace_state(h.engine.keyspace)
    # Replay is not client activity.
    assert fresh.stats.commands_processed == 0


def test_new_aof_starts_from_the_snapshot(tmp_path: Path, clock: ManualClock) -> None:
    plain = Engine(KVConfig(dir=str(tmp_path)), clock=clock)
    plain.persistence.start()
    Harness(plain).ok("HSET", "h", "f", "v")
    Harness(plain).ok("ZADD", "z", "1.5", "m", "-inf", "n")
    plain.persistence.save()
    aof = Engine(KVConfig(dir=str(tmp_path), appendonly=True), clock=clock)
    aof.persistence.start()
    assert keyspace_state(aof.keyspace) == keyspace_state(plain.keyspace)
    path = aof.persistence.aof_path
    assert as_bytes("HSET", "h", "f", "v") in logged(path)
    # A restart now reads the AOF, which wins over an older snapshot.
    Harness(aof).ok("DEL", "h")
    assert Harness(restart(aof, clock))("EXISTS", "h") == 0


def test_info_reports_the_aof(h: Harness) -> None:
    h.ok("SET", "k", "v")
    h.engine.before_reply()
    info = h("INFO", "persistence").decode()
    assert "aof_enabled:1" in info
    assert f"aof_current_size:{h.engine.persistence.aof_path.stat().st_size}" in info


def count_fsyncs(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    calls: list[int] = []
    real = os.fsync

    def fsync(fd: int) -> None:
        calls.append(fd)
        real(fd)

    monkeypatch.setattr(os, "fsync", fsync)
    return calls


def test_appendfsync_always(h: Harness, monkeypatch: pytest.MonkeyPatch) -> None:
    h.ok("CONFIG", "SET", "appendfsync", "always")
    calls = count_fsyncs(monkeypatch)
    h.ok("SET", "a", "1")
    h.ok("SET", "b", "1")
    h.engine.before_reply()
    assert len(calls) == 1
    h.engine.before_reply()
    assert len(calls) == 1


def test_appendfsync_everysec(h: Harness, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = count_fsyncs(monkeypatch)
    h.ok("SET", "a", "1")
    h.engine.before_reply()
    aof = h.engine.persistence.aof
    assert aof is not None
    aof.last_fsync = time.monotonic()
    h.engine.cron()
    assert calls == []
    aof.last_fsync -= 1.5
    h.engine.cron()
    assert len(calls) == 1
    assert not aof.unsynced
    h.engine.cron()
    assert len(calls) == 1


async def test_everysec_fsyncs_in_a_thread(h: Harness) -> None:
    h.ok("SET", "a", "1")
    h.engine.before_reply()
    p = h.engine.persistence
    assert p.aof is not None
    p.aof.last_fsync -= 2
    h.engine.cron()
    fut = p._fsync
    assert fut is not None
    await fut
    assert p._fsync is None
    assert not p.aof.unsynced


def test_appendfsync_no(h: Harness, monkeypatch: pytest.MonkeyPatch) -> None:
    h.ok("CONFIG", "SET", "appendfsync", "no")
    calls = count_fsyncs(monkeypatch)
    h.ok("SET", "a", "1")
    h.engine.before_reply()
    assert h.engine.persistence.aof is not None
    h.engine.persistence.aof.last_fsync -= 5
    h.engine.cron()
    assert calls == []


def test_write_errors_refuse_writes_until_fixed(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    def full(fd: int, data: object) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")

    real_write = os.write
    monkeypatch.setattr(os, "write", full)
    h.ok("SET", "a", "1")
    h.engine.before_reply()
    assert h.err("SET", "b", "2") == (
        "MISCONF Errors writing to the AOF file: No space left on device"
    )
    assert h("GET", "a") == b"1"
    assert "aof_last_write_status:err" in h("INFO", "persistence").decode()
    monkeypatch.setattr(os, "write", real_write)
    h.engine.cron()
    assert h.ok("SET", "b", "2") == b"OK"
    h.engine.before_reply()
    assert logged(h.engine.persistence.aof_path)[-2:] == [
        as_bytes("SET", "a", "1"),
        as_bytes("SET", "b", "2"),
    ]


def test_partial_writes_are_resumed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = AofWriter(tmp_path / "a.aof")
    writer.feed(0, [[b"SET", b"k", b"v" * 100]])
    real_write = os.write
    monkeypatch.setattr(os, "write", lambda fd, data: real_write(fd, bytes(data[:7])))
    writer.write()
    assert writer.pending == 0
    assert writer.size == len(encode_command(b"SELECT", 0)) + len(
        encode_command(b"SET", b"k", b"v" * 100)
    )
    writer.close()


@pytest.mark.parametrize(
    ("content", "message"),
    [
        (encode_command("NOSUCH", "x"), "unknown command 'NOSUCH'"),
        (b"*1\r\n$x\r\n", "bad file format near offset 0"),
        (
            encode_command("PING") + b"*1\r\n$x\r\n" + encode_command("PING"),
            "bad file format near offset 14",
        ),
    ],
)
def test_load_errors(
    config: KVConfig, clock: ManualClock, content: bytes, message: str
) -> None:
    Path(config.dir, config.appendfilename).write_bytes(content)
    engine = Engine(config, clock=clock)
    with pytest.raises(AofError, match=message):
        engine.persistence.start()


async def test_shutdown_syncs_and_closes(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = count_fsyncs(monkeypatch)
    h.ok("SET", "a", "1")
    await h.engine.persistence.shutdown()
    assert calls
    assert h.engine.persistence.aof is None
    await asyncio.sleep(0)
    assert logged(h.engine.persistence.aof_path)[-1] == as_bytes("SET", "a", "1")


UNITS = [
    [["SET", "a", "1"]],
    [["MULTI"], ["SET", "b", "2"], ["INCR", "a"], ["EXEC"]],
    [["SET", "c", "3"]],
    [["SELECT", "1"]],
    [["RPUSH", "l", "x", "y"]],
]


def unit_bytes(unit: list[list[str]]) -> bytes:
    return b"".join(encode_command(*argv) for argv in unit)


def expected_state(units: list[list[list[str]]], clock: ManualClock) -> Any:
    h = Harness(Engine(clock=clock))
    for argv in (argv for unit in units for argv in unit):
        h.ok(*argv)
    return keyspace_state(h.engine.keyspace)


def test_truncated_tail_is_cut_back(config: KVConfig, clock: ManualClock) -> None:
    data = b"".join(unit_bytes(u) for u in UNITS)
    boundaries = [0]
    for unit in UNITS:
        boundaries.append(boundaries[-1] + len(unit_bytes(unit)))
    path = Path(config.dir, config.appendfilename)
    for cut in range(len(data) + 1):
        complete = max(i for i, b in enumerate(boundaries) if b <= cut)
        path.write_bytes(data[:cut])
        engine = Engine(config, clock=clock)
        engine.persistence.start()
        assert keyspace_state(engine.keyspace) == expected_state(
            UNITS[:complete], clock
        ), f"cut at {cut}"
        assert path.stat().st_size == boundaries[complete]


def test_appending_after_a_truncated_load(h: Harness, clock: ManualClock) -> None:
    h.ok("SET", "a", "1")
    h.engine.before_reply()
    path = h.engine.persistence.aof_path
    with path.open("ab") as f:
        f.write(encode_command("SET", "b", "2")[:-3])
    fresh = restart(h.engine, clock)
    Harness(fresh).ok("SET", "c", "3")
    again = restart(fresh, clock)
    assert sorted(Harness(again)("KEYS", "*")) == [b"a", b"c"]


@pytest.mark.parametrize(
    "content",
    [
        encode_command("SET", "a", "1") + b"*3\r\n$3\r\nSET",
        encode_command("MULTI") + encode_command("SET", "a", "1"),
    ],
)
def test_truncated_tail_can_be_fatal(
    config: KVConfig, clock: ManualClock, content: bytes
) -> None:
    config.aof_load_truncated = False
    path = Path(config.dir, config.appendfilename)
    path.write_bytes(content)
    with pytest.raises(AofError, match="set aof-load-truncated to yes"):
        Engine(config, clock=clock).persistence.start()
    assert path.read_bytes() == content


def temp_files(engine: Engine) -> list[Path]:
    return list(Path(engine.config.dir).glob("temp-*"))


async def test_bgrewriteaof_compacts_while_writes_continue(
    h: Harness, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(persistence, "BGSAVE_CHUNK_KEYS", 2)
    monkeypatch.setattr(persistence, "REWRITE_SYNC_TAIL", 0)
    for _ in range(200):
        h.ok("INCR", "counter")
    h.ok("RPUSH", "big", *range(300))
    h.ok("ZADD", "z", *[x for i in range(100) for x in (i / 3, f"m{i}")])
    h.ok("SET", "ttl", "v", "EX", "500")
    h.ok("SELECT", "5")
    h.ok("HSET", "h", *range(200))
    h.engine.before_reply()
    p = h.engine.persistence
    assert h("BGREWRITEAOF") == b"Background append only file rewriting started"
    assert h.err("BGREWRITEAOF") == persistence.REWRITE_IN_PROGRESS
    rng = random.Random(7)
    while p.rewrite_in_progress:
        for _ in range(3):
            h(*random_command(rng))
        h.engine.before_reply()
        await asyncio.sleep(0)
    assert p.last_rewrite_ok
    assert p.aof_rewrites == 1
    h.ok("SET", "after", "swap")
    h.engine.before_reply()
    assert as_bytes("INCR", "counter") not in logged(p.aof_path)
    assert not temp_files(h.engine)
    fresh = restart(h.engine, clock)
    assert keyspace_state(fresh.keyspace) == keyspace_state(h.engine.keyspace)
    info = h("INFO", "persistence").decode()
    assert "aof_rewrites:1" in info
    assert f"aof_base_size:{p.aof_base_size}" in info


def test_bgrewriteaof_needs_an_event_loop(h: Harness) -> None:
    assert h.err("BGREWRITEAOF") == "ERR AOF rewrites need a running event loop"


async def test_rewrite_is_abandoned_when_writes_pile_up(
    h: Harness, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(persistence, "BGSAVE_CHUNK_KEYS", 1)
    monkeypatch.setattr(persistence, "REWRITE_BUFFER_LIMIT", 50)
    for i in range(20):
        h.ok("SET", f"k{i}", i)
    h.ok("BGREWRITEAOF")
    for i in range(20):
        h.ok("SET", f"k{i}", "changed")
    await h.engine.persistence.wait_rewrite()
    assert not h.engine.persistence.last_rewrite_ok
    assert "aof_last_bgrewrite_status:err" in h("INFO", "persistence").decode()
    assert not temp_files(h.engine)
    # The old file is still the live AOF.
    fresh = restart(h.engine, clock)
    assert keyspace_state(fresh.keyspace) == keyspace_state(h.engine.keyspace)


async def test_shutdown_abandons_a_rewrite(
    h: Harness, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(persistence, "BGSAVE_CHUNK_KEYS", 1)
    for i in range(20):
        h.ok("SET", f"k{i}", i)
    h.ok("BGREWRITEAOF")
    await h.engine.persistence.shutdown()
    assert not temp_files(h.engine)
    assert len(logged(h.engine.persistence.aof_path)) == 21


async def test_auto_rewrite(h: Harness) -> None:
    h.ok("CONFIG", "SET", "auto-aof-rewrite-min-size", "1kb")
    p = h.engine.persistence
    h.engine.cron()
    assert not p.rewrite_in_progress
    for _ in range(100):
        h.ok("SET", "k", "v" * 20)
    h.engine.cron()
    assert p.rewrite_in_progress
    await p.wait_rewrite()
    assert len(logged(p.aof_path)) == 2
    h.ok("CONFIG", "SET", "auto-aof-rewrite-percentage", "0")
    for _ in range(100):
        h.ok("SET", "k", "v" * 20)
    h.engine.cron()
    assert not p.rewrite_in_progress


@pytest.fixture
def plain(tmp_path: Path, clock: ManualClock) -> Harness:
    engine = Engine(KVConfig(dir=str(tmp_path)), clock=clock)
    engine.persistence.start()
    return Harness(engine)


async def test_turning_appendonly_on_and_off(
    plain: Harness, clock: ManualClock
) -> None:
    p = plain.engine.persistence
    plain.ok("RPUSH", "l", "a", "b")
    plain.ok("CONFIG", "SET", "appendonly", "yes")
    assert p.rewrite_in_progress
    plain.ok("RPUSH", "l", "c")
    await p.wait_rewrite()
    assert p.aof is not None
    plain.ok("SET", "k", "v")
    fresh = restart(plain.engine, clock)
    assert keyspace_state(fresh.keyspace) == keyspace_state(plain.engine.keyspace)
    plain.ok("CONFIG", "SET", "appendonly", "no")
    assert p.aof is None
    assert "aof_enabled:0" in plain("INFO", "persistence").decode()
    size = p.aof_path.stat().st_size
    plain.ok("SET", "k2", "v")
    plain.engine.before_reply()
    assert p.aof_path.stat().st_size == size


def test_turning_appendonly_on_without_a_loop(
    plain: Harness, clock: ManualClock
) -> None:
    plain.ok("SADD", "s", "x")
    plain.ok("CONFIG", "SET", "appendonly", "yes")
    plain.ok("SADD", "s", "y")
    fresh = restart(plain.engine, clock)
    assert Harness(fresh)("SCARD", "s") == 2


async def test_appendonly_off_cancels_a_running_rewrite(
    plain: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(persistence, "BGSAVE_CHUNK_KEYS", 1)
    for i in range(10):
        plain.ok("SET", f"k{i}", i)
    plain.ok("CONFIG", "SET", "appendonly", "yes")
    plain.ok("CONFIG", "SET", "appendonly", "no")
    await plain.engine.persistence.wait_rewrite()
    assert plain.engine.persistence.aof is None
    assert not plain.engine.persistence.aof_path.exists()


async def test_rewrite_with_appendonly_off_only_writes_the_file(plain: Harness) -> None:
    plain.ok("SET", "k", "v")
    plain.ok("BGREWRITEAOF")
    await plain.engine.persistence.wait_rewrite()
    assert plain.engine.persistence.aof is None
    assert logged(plain.engine.persistence.aof_path) == [
        as_bytes("SELECT", 0),
        as_bytes("SET", "k", "v"),
    ]
