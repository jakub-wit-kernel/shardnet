# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import random
import struct
import zlib
from pathlib import Path

import pytest

from shardnet.kv.db import Keyspace
from shardnet.kv.snapshot import (
    BinaryFormat,
    SnapshotError,
    SnapshotJob,
    load_snapshot,
    save_snapshot,
)

from .conftest import Harness, ManualClock, keyspace_state


def populate(h: Harness) -> None:
    h.ok("SET", "str", "hello")
    h.ok("SET", "empty", "")
    h.ok("SET", "big", "x" * 70_000)
    h.ok("SET", "ttl", "v", "PX", "5000")
    h.ok("RPUSH", "list", "a", "b", "c", "a")
    h.ok("HSET", "hash", "f1", "v1", "f2", "")
    h.ok("SADD", "set", "m1", "m2", "m3")
    h.ok("ZADD", "zset", "1.5", "a", "-inf", "b", "inf", "c", "0", "d")
    h.ok("SELECT", "9")
    h.ok("SET", "str", "in db 9")
    h.ok("HSET", "h9", *[str(i) for i in range(400)])
    h.ok("SELECT", "0")


def fresh(clock: ManualClock) -> Keyspace:
    return Keyspace(clock=clock, rng=random.Random(2))


def test_round_trip_every_type(h: Harness, clock: ManualClock, tmp_path: Path) -> None:
    populate(h)
    path = tmp_path / "dump.snkv"
    assert save_snapshot(h.engine.keyspace, path) == 10
    loaded = fresh(clock)
    result = load_snapshot(path, loaded)
    assert result.keys == 10
    assert result.expired == 0
    assert set(result.aux) == {"ctime", "used-mem"}
    assert keyspace_state(loaded) == keyspace_state(h.engine.keyspace)
    assert loaded.used_memory > 0
    assert not list(tmp_path.glob("temp-*"))


def test_expired_keys_are_skipped(
    h: Harness, clock: ManualClock, tmp_path: Path
) -> None:
    populate(h)
    path = tmp_path / "dump.snkv"
    save_snapshot(h.engine.keyspace, path)
    clock.advance(5000)
    loaded = fresh(clock)
    result = load_snapshot(path, loaded)
    assert result.expired == 1
    assert loaded.dbs[0].data.get(b"ttl") is None


def test_keys_expired_at_save_time_are_not_written(
    h: Harness, clock: ManualClock, tmp_path: Path
) -> None:
    h.ok("SET", "gone", "v", "PX", "10")
    h.ok("SET", "kept", "v")
    clock.advance(10)
    path = tmp_path / "dump.snkv"
    assert save_snapshot(h.engine.keyspace, path) == 1


def test_empty_keyspace(clock: ManualClock, tmp_path: Path) -> None:
    path = tmp_path / "dump.snkv"
    assert save_snapshot(fresh(clock), path) == 0
    assert load_snapshot(path, fresh(clock)).keys == 0


def test_overwrites_atomically(h: Harness, clock: ManualClock, tmp_path: Path) -> None:
    path = tmp_path / "dump.snkv"
    h.ok("SET", "a", "1")
    save_snapshot(h.engine.keyspace, path)
    h.ok("SET", "a", "2")
    save_snapshot(h.engine.keyspace, path)
    loaded = fresh(clock)
    load_snapshot(path, loaded)
    assert keyspace_state(loaded) == {(0, b"a"): (b"2", None)}


def write_raw(path: Path, body: bytes) -> None:
    """A file with a valid checksum around arbitrary records."""
    data = body + b"\xff"
    path.write_bytes(data + struct.pack(">I", zlib.crc32(data)))


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda d: b"NOPE" + d[4:], "is not a snapshot file"),
        (lambda d: d[:4] + b"\x09" + d[5:], "unsupported snapshot version 9"),
        (lambda d: d[:-6] + bytes([d[-6] ^ 1]) + d[-5:], "checksum mismatch"),
        (lambda d: d[:-1], "checksum mismatch"),
        (lambda d: d[:3], "is not a snapshot file"),
    ],
)
def test_damaged_files_are_rejected(
    h: Harness, clock: ManualClock, tmp_path: Path, mutate: object, message: str
) -> None:
    populate(h)
    path = tmp_path / "dump.snkv"
    save_snapshot(h.engine.keyspace, path)
    path.write_bytes(mutate(path.read_bytes()))  # type: ignore[operator]
    loaded = fresh(clock)
    with pytest.raises(SnapshotError, match=message):
        load_snapshot(path, loaded)
    assert loaded.key_count() == 0


@pytest.mark.parametrize(
    ("body", "message"),
    [
        (b"\xfe\x63", "uses database 99 but only 16 are configured"),
        (b"\x07\x01k", "unknown record type 0x7"),
        (b"\x00\x05ab", "snapshot truncated"),
        (b"\xfe" + b"\xff" * 10, "varint too long"),
    ],
)
def test_malformed_records(
    clock: ManualClock, tmp_path: Path, body: bytes, message: str
) -> None:
    path = tmp_path / "bad.snkv"
    write_raw(path, b"SNKV\x01" + body)
    with pytest.raises(SnapshotError, match=message):
        load_snapshot(path, fresh(clock))


def test_trailing_data_is_rejected(clock: ManualClock, tmp_path: Path) -> None:
    path = tmp_path / "bad.snkv"
    data = b"SNKV\x01\xff\x00"
    path.write_bytes(data + struct.pack(">I", zlib.crc32(data)))
    with pytest.raises(SnapshotError, match="trailing data"):
        load_snapshot(path, fresh(clock))


def test_unknown_aux_fields_are_kept(clock: ManualClock, tmp_path: Path) -> None:
    path = tmp_path / "aux.snkv"
    write_raw(path, BinaryFormat().header({"future": "thing"}))
    assert load_snapshot(path, fresh(clock)).aux == {"future": "thing"}


def test_job_steps_in_bounded_chunks(h: Harness) -> None:
    for i in range(10):
        h.ok("SET", f"k{i}", "v")
    h.ok("SELECT", "3")
    h.ok("SET", "other", "v")
    job = SnapshotJob(h.engine.keyspace, BinaryFormat())
    chunks = []
    while not job.done:
        chunks.append(job.step(3))
    assert job.keys_written == 11
    # Two SELECT records: one per non-empty database.
    assert b"".join(chunks).count(b"\xfe") == 2
    assert job.step(3) == b""


def test_job_preserve_captures_old_value(h: Harness) -> None:
    h.ok("SET", "a", "old")
    h.ok("SET", "b", "old")
    fmt = BinaryFormat()
    job = SnapshotJob(h.engine.keyspace, fmt)
    job.preserve(0, b"a")
    h.engine.keyspace.dbs[0].set(b"a", b"new")
    data = b""
    while not job.done:
        data += job.step(10)
    assert fmt.entry(b"a", b"old", None) in data
    assert b"new" not in data
    assert job.keys_preserved == 1
