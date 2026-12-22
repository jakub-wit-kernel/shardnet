# SPDX-License-Identifier: Apache-2.0
"""Point-in-time snapshots: the file format, a background walker and loading.

File format
-----------

A snapshot is a stream of records protected by one CRC-32::

    file     := "SNKV" version:u8 record* EOF:0xFF crc:u32
    record   := AUX:0xFA name:str value:str
              | SELECT:0xFE db:varint
              | EXPIRE:0xFD unix_ms:i64 entry
              | entry
    entry    := type:u8 key:str payload
    payload  := str                                  type 0, string
              | count:varint str*                    type 1, list
              | count:varint (field:str value:str)*  type 2, hash
              | count:varint str*                    type 3, set
              | count:varint (member:str score:f64)* type 4, sorted set
    str      := length:varint byte*

Integers are big-endian, ``varint`` is unsigned LEB128 and ``crc`` is
the CRC-32 (zlib polynomial) of every byte before it, the EOF marker
included. Readers ignore AUX fields they do not know, so metadata can be
added without a version bump. A file is written under a temporary name,
fsynced and renamed into place, so a crash never leaves a torn snapshot
where a good one was.

Point in time without fork
--------------------------

Redis gets a consistent background snapshot from ``fork``'s
copy-on-write pages. Here :class:`SnapshotJob` gets the same result at
key granularity: at start it records the set of keys of every database
(a pointer copy, no values), then serializes them a chunk at a time
between commands. The keyspace calls :meth:`SnapshotJob.preserve` before
any key changes or disappears; if the job has not reached that key yet,
it serializes the old value right then. Keys created after the start are
not in the recorded set and so are not written, which is exactly the
state at the instant the job began.

The walker is format-agnostic: the AOF rewrite drives the same job with
a format that emits commands instead of binary records.
"""

from __future__ import annotations

import os
import struct
import time
import zlib
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Protocol

from shardnet.common.errors import ShardnetError

from .containers import HashValue, SetValue
from .db import Keyspace, Value
from .zset import ZSet

__all__ = [
    "BinaryFormat",
    "DumpFormat",
    "LoadResult",
    "SnapshotError",
    "SnapshotJob",
    "SnapshotWriter",
    "fsync_dir",
    "load_snapshot",
    "save_snapshot",
    "snapshot_aux",
]

MAGIC: Final = b"SNKV"
VERSION: Final = 1

OP_AUX: Final = 0xFA
OP_EXPIRE: Final = 0xFD
OP_SELECT: Final = 0xFE
OP_EOF: Final = 0xFF

T_STRING: Final = 0
T_LIST: Final = 1
T_HASH: Final = 2
T_SET: Final = 3
T_ZSET: Final = 4

_I64: Final = struct.Struct(">q")
_F64: Final = struct.Struct(">d")
_U32: Final = struct.Struct(">I")


class SnapshotError(ShardnetError):
    """A snapshot file is damaged or not a snapshot at all."""


def _varint(n: int) -> bytes:
    out = bytearray()
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def _str(data: bytes) -> bytes:
    return _varint(len(data)) + data


class DumpFormat(Protocol):
    """How a :class:`SnapshotJob` serializes what it walks."""

    def select(self, db: int) -> bytes: ...

    def entry(self, key: bytes, value: Value, expire_ms: int | None) -> bytes: ...


class BinaryFormat:
    """The snapshot file's record encoding."""

    def header(self, aux: dict[str, str]) -> bytes:
        out = [MAGIC, bytes([VERSION])]
        for name, value in aux.items():
            out += [bytes([OP_AUX]), _str(name.encode()), _str(value.encode())]
        return b"".join(out)

    def select(self, db: int) -> bytes:
        return bytes([OP_SELECT]) + _varint(db)

    def entry(self, key: bytes, value: Value, expire_ms: int | None) -> bytes:
        out = bytearray()
        if expire_ms is not None:
            out.append(OP_EXPIRE)
            out += _I64.pack(expire_ms)
        if isinstance(value, bytes):
            out.append(T_STRING)
            out += _str(key) + _str(value)
            return bytes(out)
        if isinstance(value, deque):
            out.append(T_LIST)
            out += _str(key) + _varint(len(value))
            for item in value:
                out += _str(item)
        elif isinstance(value, HashValue):
            out.append(T_HASH)
            out += _str(key) + _varint(len(value))
            for f, v in value.items():
                out += _str(f) + _str(v)
        elif isinstance(value, SetValue):
            out.append(T_SET)
            out += _str(key) + _varint(len(value))
            for member in value:
                out += _str(member)
        else:
            out.append(T_ZSET)
            out += _str(key) + _varint(len(value))
            for node in value.sl:
                out += _str(node.member) + _F64.pack(node.score)
        return bytes(out)


@dataclass(slots=True)
class _DbState:
    pending: dict[bytes, None]
    preserved: dict[bytes, bytes] = field(default_factory=dict)


class SnapshotJob:
    """Serialize the keyspace as it was at construction, a chunk at a time.

    The owner must route the keyspace's ``before_write`` and ``flushed``
    events to :meth:`preserve` and :meth:`preserve_db` while the job is
    unfinished.
    """

    def __init__(self, keyspace: Keyspace, fmt: DumpFormat) -> None:
        self.ks = keyspace
        self.fmt = fmt
        self.started_ms = keyspace.now()
        self._dbs = [_DbState(dict.fromkeys(db.data.keys())) for db in keyspace.dbs]
        self._db = 0
        self._selected = False
        self.keys_written = 0
        self.keys_preserved = 0
        # The database of the last select() emitted; -1 before the first.
        self.last_selected = -1

    @property
    def done(self) -> bool:
        return self._db >= len(self._dbs)

    def _encode(self, db_index: int, key: bytes) -> bytes:
        db = self.ks.dbs[db_index]
        entry = db.data.get(key)
        if entry is None:
            return b""
        expire = db.expires.get(key)
        if expire is not None and expire <= self.started_ms:
            return b""
        return self.fmt.entry(key, entry.value, expire)

    def preserve(self, db_index: int, key: bytes) -> None:
        """``key`` is about to change: capture it now if still unwritten."""
        state = self._dbs[db_index]
        if key in state.pending:
            del state.pending[key]
            state.preserved[key] = self._encode(db_index, key)
            self.keys_preserved += 1

    def preserve_db(self, db_index: int) -> None:
        """Every key of a database is about to go (FLUSHDB)."""
        for key in list(self._dbs[db_index].pending):
            self.preserve(db_index, key)

    def step(self, max_keys: int) -> bytes:
        """Serialize up to ``max_keys`` more keys; b"" once :attr:`done`."""
        out: list[bytes] = []
        budget = max_keys
        while budget > 0 and not self.done:
            state = self._dbs[self._db]
            if state.pending:
                # popitem is O(1); pulling from the front of a dict that is
                # being emptied is not.
                key, _ = state.pending.popitem()
                data = self._encode(self._db, key)
            elif state.preserved:
                _, data = state.preserved.popitem()
            else:
                self._db += 1
                self._selected = False
                continue
            budget -= 1
            if not data:
                continue
            if not self._selected:
                out.append(self.fmt.select(self._db))
                self._selected = True
                self.last_selected = self._db
            out.append(data)
            self.keys_written += 1
        return b"".join(out)


class SnapshotWriter:
    """Write a snapshot to a temporary file, then atomically replace ``path``.

    :meth:`write` and :meth:`commit` do blocking I/O and may run in a
    worker thread; calls must not overlap.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self.tmp = path.with_name(f"temp-{os.getpid()}-{path.name}")
        self._file = self.tmp.open("wb")
        self._crc = 0
        self.size = 0

    def write(self, data: bytes) -> None:
        self._crc = zlib.crc32(data, self._crc)
        self._file.write(data)
        self.size += len(data)

    def commit(self) -> None:
        self.write(bytes([OP_EOF]))
        self._file.write(_U32.pack(self._crc))
        self.size += _U32.size
        self._file.flush()
        os.fsync(self._file.fileno())
        self._file.close()
        os.replace(self.tmp, self.path)
        fsync_dir(self.path.parent)

    def abort(self) -> None:
        self._file.close()
        self.tmp.unlink(missing_ok=True)


def fsync_dir(path: Path) -> None:
    """Make a rename in ``path`` durable (a no-op where unsupported)."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def snapshot_aux(keyspace: Keyspace) -> dict[str, str]:
    return {
        "ctime": str(int(time.time())),
        "used-mem": str(keyspace.used_memory),
    }


def save_snapshot(keyspace: Keyspace, path: Path) -> int:
    """Write the whole keyspace to ``path`` in the foreground; returns keys."""
    fmt = BinaryFormat()
    job = SnapshotJob(keyspace, fmt)
    writer = SnapshotWriter(path)
    try:
        writer.write(fmt.header(snapshot_aux(keyspace)))
        while not job.done:
            writer.write(job.step(1024))
        writer.commit()
    except BaseException:
        writer.abort()
        raise
    return job.keys_written


@dataclass(slots=True)
class LoadResult:
    keys: int = 0
    expired: int = 0
    aux: dict[str, str] = field(default_factory=dict)


class _Reader:
    __slots__ = ("data", "pos")

    def __init__(self, data: memoryview) -> None:
        self.data = data
        self.pos = 0

    def take(self, n: int) -> bytes:
        end = self.pos + n
        if end > len(self.data):
            raise SnapshotError("snapshot truncated")
        chunk = bytes(self.data[self.pos : end])
        self.pos = end
        return chunk

    def byte(self) -> int:
        return self.take(1)[0]

    def varint(self) -> int:
        n = shift = 0
        while True:
            b = self.byte()
            n |= (b & 0x7F) << shift
            if b < 0x80:
                return n
            shift += 7
            if shift > 63:
                raise SnapshotError("varint too long")

    def str(self) -> bytes:
        return self.take(self.varint())


def _read_value(r: _Reader, kind: int) -> Value:
    if kind == T_STRING:
        return r.str()
    count = r.varint()
    if kind == T_LIST:
        return deque(r.str() for _ in range(count))
    if kind == T_HASH:
        return HashValue((r.str(), r.str()) for _ in range(count))
    if kind == T_SET:
        return SetValue(r.str() for _ in range(count))
    zset = ZSet()
    for _ in range(count):
        member = r.str()
        zset.set(member, _F64.unpack(r.take(_F64.size))[0])
    return zset


def load_snapshot(
    path: Path, keyspace: Keyspace, *, now_ms: Callable[[], int] | None = None
) -> LoadResult:
    """Load ``path`` into ``keyspace``, skipping keys already expired.

    The checksum is verified before anything is loaded, so a damaged
    file leaves the keyspace untouched.
    """
    raw = path.read_bytes()
    if len(raw) < len(MAGIC) + 1 + 1 + _U32.size or raw[: len(MAGIC)] != MAGIC:
        raise SnapshotError(f"{path} is not a snapshot file")
    if raw[len(MAGIC)] != VERSION:
        raise SnapshotError(f"unsupported snapshot version {raw[len(MAGIC)]}")
    (crc,) = _U32.unpack(raw[-_U32.size :])
    if zlib.crc32(raw[: -_U32.size]) != crc:
        raise SnapshotError(f"{path}: checksum mismatch")
    now = (now_ms or keyspace.now)()
    result = LoadResult()
    r = _Reader(memoryview(raw)[: -_U32.size])
    r.pos = len(MAGIC) + 1
    db = keyspace.dbs[0]
    while True:
        op = r.byte()
        if op == OP_EOF:
            break
        if op == OP_AUX:
            name = r.str().decode("utf-8", "replace")
            result.aux[name] = r.str().decode("utf-8", "replace")
            continue
        if op == OP_SELECT:
            index = r.varint()
            if index >= len(keyspace.dbs):
                raise SnapshotError(
                    f"snapshot uses database {index} but only "
                    f"{len(keyspace.dbs)} are configured"
                )
            db = keyspace.dbs[index]
            continue
        expire: int | None = None
        if op == OP_EXPIRE:
            (expire,) = _I64.unpack(r.take(_I64.size))
            op = r.byte()
        if op > T_ZSET:
            raise SnapshotError(f"unknown record type {op:#x}")
        key = r.str()
        value = _read_value(r, op)
        if expire is not None and expire <= now:
            result.expired += 1
            continue
        db.set(key, value)
        if expire is not None:
            db.set_expire(key, expire)
        result.keys += 1
    if r.pos != len(r.data):
        raise SnapshotError("trailing data after the end of the snapshot")
    keyspace.settle()
    return result
