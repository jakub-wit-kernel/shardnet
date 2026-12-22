# SPDX-License-Identifier: Apache-2.0
"""Durable store of consumer group offsets: a compacted append-only file.

Every commit appends one entry per partition to ``offsets.log``; the
latest entry for a ``(group, topic, partition)`` key wins, and an entry
with offset -1 is a tombstone that deletes the key. Entries are framed
as::

    uint32 length, uint32 crc32(payload), payload

with the payload holding group, topic, partition, offset, metadata and
commit time. Loading replays the file into memory and truncates a torn
or corrupt tail, exactly like segment recovery, so a crash in the middle
of a commit loses at most that commit.

Because only the newest entry per key matters, the file is compacted by
rewriting the live entries to a temporary file, fsyncing it and
renaming it over the old one once dead entries outnumber live ones.

The store is synchronous. Its owner serializes calls and may run them
in a worker thread to keep fsync off the event loop.
"""

from __future__ import annotations

import os
import struct
import zlib
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from shardnet.common.log import get_logger

from .clock import Clock, wall_ms
from .wire import DecodeError, Reader, Writer

__all__ = ["CommittedOffset", "OffsetStore"]

log = get_logger("mq.offsets")

_FRAME = struct.Struct(">II")
_MAX_ENTRY = 64 * 1024
FILE_NAME = "offsets.log"

Key = tuple[str, str, int]


@dataclass(frozen=True, slots=True)
class CommittedOffset:
    offset: int
    metadata: str | None
    commit_ms: int


def _encode(key: Key, value: CommittedOffset | None) -> bytes:
    group, topic, partition = key
    w = Writer()
    w.string(group)
    w.string(topic)
    w.int32(partition)
    w.int64(-1 if value is None else value.offset)
    w.string(None if value is None else value.metadata)
    w.int64(0 if value is None else value.commit_ms)
    payload = w.getvalue()
    return _FRAME.pack(len(payload), zlib.crc32(payload)) + payload


def _decode(payload: bytes) -> tuple[Key, CommittedOffset | None]:
    r = Reader(payload)
    group, topic = r.string(), r.string()
    partition, offset = r.int32(), r.int64()
    metadata, commit_ms = r.string(), r.int64()
    r.expect_end()
    if group is None or topic is None:
        raise DecodeError("null key in offset entry")
    key = (group, topic, partition)
    return key, None if offset < 0 else CommittedOffset(offset, metadata, commit_ms)


class OffsetStore:
    """Committed offsets of every group, persisted under ``directory``."""

    def __init__(
        self,
        directory: Path,
        *,
        fsync: bool = True,
        compact_min_entries: int = 1000,
        clock: Clock = wall_ms,
    ) -> None:
        self.directory = directory
        self.path = directory / FILE_NAME
        self.fsync = fsync
        self.compact_min_entries = compact_min_entries
        self.clock = clock
        self._offsets: dict[Key, CommittedOffset] = {}
        self._entries = 0
        self._fd = -1

    def open(self) -> None:
        """Load the file, truncating a damaged tail."""
        self.directory.mkdir(parents=True, exist_ok=True)
        self.path.with_suffix(".tmp").unlink(missing_ok=True)
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        size = os.fstat(self._fd).st_size
        data = os.pread(self._fd, size, 0)
        pos = 0
        while pos + _FRAME.size <= size:
            length, crc = _FRAME.unpack_from(data, pos)
            end = pos + _FRAME.size + length
            if length > _MAX_ENTRY or end > size:
                break
            payload = data[pos + _FRAME.size : end]
            if zlib.crc32(payload) != crc:
                break
            try:
                key, value = _decode(payload)
            except DecodeError:
                break
            self._apply(key, value)
            self._entries += 1
            pos = end
        if pos != size:
            log.warning(
                "%s: truncating %d bytes of torn or corrupt data", self.path, size - pos
            )
            os.ftruncate(self._fd, pos)
            os.fsync(self._fd)
        log.info("loaded %d committed offset(s)", len(self._offsets))

    def _apply(self, key: Key, value: CommittedOffset | None) -> None:
        if value is None:
            self._offsets.pop(key, None)
        else:
            self._offsets[key] = value

    def _write(self, entries: list[tuple[Key, CommittedOffset | None]]) -> None:
        if not entries:
            return
        data = b"".join(_encode(k, v) for k, v in entries)
        view = memoryview(data)
        while view:
            view = view[os.write(self._fd, view) :]
        if self.fsync:
            os.fsync(self._fd)
        for key, value in entries:
            self._apply(key, value)
        self._entries += len(entries)
        if self._entries >= self.compact_min_entries and self._entries > 2 * len(
            self._offsets
        ):
            self.compact()

    def commit(
        self, group: str, offsets: Iterable[tuple[str, int, int, str | None]]
    ) -> None:
        """Persist ``(topic, partition, offset, metadata)`` for ``group``.

        All entries go out in one write, then (by default) one fsync, so
        the commit is visible only once it is durable.
        """
        now = self.clock()
        self._write(
            [
                ((group, topic, partition), CommittedOffset(offset, metadata, now))
                for topic, partition, offset, metadata in offsets
            ]
        )

    def get(self, group: str, topic: str, partition: int) -> CommittedOffset | None:
        return self._offsets.get((group, topic, partition))

    def group_offsets(self, group: str) -> dict[tuple[str, int], CommittedOffset]:
        return {
            (topic, partition): value
            for (g, topic, partition), value in self._offsets.items()
            if g == group
        }

    def groups(self) -> set[str]:
        return {group for group, _, _ in self._offsets}

    def delete_topic(self, topic: str) -> None:
        """Tombstone every group's offsets for a deleted topic."""
        self._write([(key, None) for key in self._offsets if key[1] == topic])

    def delete_group(self, group: str) -> None:
        self._write([(key, None) for key in self._offsets if key[0] == group])

    def compact(self) -> None:
        """Rewrite the file with only the live entries."""
        tmp = self.path.with_suffix(".tmp")
        live = list(self._offsets.items())
        with tmp.open("wb") as f:
            f.write(b"".join(_encode(k, v) for k, v in live))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.path)
        dir_fd = os.open(self.directory, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
        os.close(self._fd)
        self._fd = os.open(self.path, os.O_RDWR | os.O_APPEND)
        log.debug("compacted %d entries to %d", self._entries, len(live))
        self._entries = len(live)

    @property
    def entries(self) -> int:
        """Entries in the file, live or superseded."""
        return self._entries

    def close(self) -> None:
        if self._fd >= 0:
            os.fsync(self._fd)
            os.close(self._fd)
            self._fd = -1
