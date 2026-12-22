# SPDX-License-Identifier: Apache-2.0
"""Topics, their partitions, and the directory layout on disk.

Layout under the broker's data directory::

    topics/<name>/topic.json      partition count and config overrides
    topics/<name>/<partition>/    segment files of one partition

``topic.json`` is written to a temporary file, fsynced and renamed, so a
crash leaves either the old or the new metadata, never a torn file. Only
the overrides are stored, so a topic without overrides follows changes
to the broker's defaults. Deleting a topic renames its directory to a
hidden ``.deleting-*`` name first (atomic), then removes it; leftovers
from a crash mid-delete are cleaned up on the next start.

:class:`Partition` wraps a :class:`PartitionLog` for asyncio: it
serializes writers with a lock, runs fsync in a worker thread so the
event loop keeps serving, and wakes long-polling fetches when the high
watermark moves.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path

from shardnet.common.errors import ConfigError
from shardnet.common.log import get_logger

from .clock import Clock, wall_ms
from .config import FsyncPolicy, TopicConfig
from .errors import ErrorCode, MQError
from .log import AppendResult, PartitionLog
from .records import BatchHeader, read_header

__all__ = [
    "Partition",
    "Topic",
    "TopicManager",
    "split_batches",
    "validate_topic_name",
]

log = get_logger("mq.topics")

_NAME_RE = re.compile(r"[A-Za-z0-9._-]{1,200}")
META_FILE = "topic.json"


def validate_topic_name(name: str) -> None:
    """Raise ``INVALID_TOPIC`` unless ``name`` is safe as a directory name."""
    if not _NAME_RE.fullmatch(name) or name in (".", ".."):
        raise MQError(
            ErrorCode.INVALID_TOPIC,
            f"{name!r}: use 1-200 letters, digits, '.', '_' or '-'",
        )
    if name.startswith("__"):
        raise MQError(ErrorCode.INVALID_TOPIC, f"{name!r}: '__' names are reserved")


def split_batches(data: bytes) -> Iterator[bytes]:
    """Cut concatenated batches apart by their headers (no CRC check yet)."""
    pos = 0
    while pos < len(data):
        header = read_header(data, pos)
        end = pos + header.size
        if end > len(data):
            raise MQError(ErrorCode.CORRUPT_MESSAGE, "truncated batch in request")
        yield data[pos:end]
        pos = end


class Partition:
    """One partition of a topic, safe to use from many tasks."""

    def __init__(self, topic: str, index: int, plog: PartitionLog) -> None:
        self.topic = topic
        self.index = index
        self.log = plog
        self.closed = False
        self._lock = asyncio.Lock()
        self._waiters: set[asyncio.Future[None]] = set()

    def _check_open(self) -> None:
        if self.closed:
            raise MQError(
                ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                f"{self.topic}/{self.index} was deleted",
            )

    async def append(self, data: bytes, *, durable: bool = False) -> AppendResult:
        """Append the batches in ``data`` atomically with respect to validation.

        Every batch is validated before the first is written, so a request
        is either rejected whole or appended whole. With ``durable`` (or the
        ``always`` policy) the data is fsynced before returning.
        """
        async with self._lock:
            self._check_open()
            checked: list[tuple[bytes, BatchHeader]] = [
                (batch, self.log.validate(batch)) for batch in split_batches(data)
            ]
            if not checked:
                raise MQError(ErrorCode.CORRUPT_MESSAGE, "no record batch in request")
            results = [self.log.append(b, h) for b, h in checked]
            if durable or self.log.config.fsync is FsyncPolicy.ALWAYS:
                await asyncio.to_thread(self.log.flush)
        self._wake()
        return AppendResult(results[0].base_offset, results[-1].last_offset)

    def read(self, offset: int, max_bytes: int, *, min_one: bool = True) -> bytes:
        self._check_open()
        return self.log.read(offset, max_bytes, min_one=min_one)

    @property
    def high_watermark(self) -> int:
        return self.log.high_watermark

    @property
    def log_start_offset(self) -> int:
        return self.log.log_start_offset

    def watch(self, waiter: asyncio.Future[None]) -> None:
        """Resolve ``waiter`` at the next high watermark move (or close)."""
        if self.closed:
            if not waiter.done():
                waiter.set_result(None)
            return
        self._waiters.add(waiter)

    def unwatch(self, waiter: asyncio.Future[None]) -> None:
        self._waiters.discard(waiter)

    def _wake(self) -> None:
        waiters, self._waiters = self._waiters, set()
        for waiter in waiters:
            if not waiter.done():
                waiter.set_result(None)

    async def maintain(self) -> None:
        """Periodic upkeep: interval fsync and retention."""
        async with self._lock:
            if self.closed:
                return
            if self.log.flush_due():
                await asyncio.to_thread(self.log.flush)
            self.log.apply_retention()

    async def close(self, *, delete: bool = False) -> None:
        async with self._lock:
            if self.closed:
                return
            self.closed = True
            if delete:
                self.log.delete()
            else:
                await asyncio.to_thread(self.log.close)
        self._wake()


@dataclass
class Topic:
    name: str
    config: TopicConfig
    overrides: dict[str, str]
    partitions: list[Partition]
    directory: Path


class TopicManager:
    """Creates, opens, lists and deletes topics under ``root/topics``.

    ``max_batch_limit`` bounds the ``max_batch_bytes`` a new topic may
    set: the broker passes its frame limit minus headroom, so any batch
    a topic accepts can also be fetched in one response frame.
    """

    def __init__(
        self,
        root: Path,
        defaults: TopicConfig,
        *,
        max_partitions: int = 1024,
        max_batch_limit: int | None = None,
        clock: Clock = wall_ms,
    ) -> None:
        self.root = root / "topics"
        self.defaults = defaults
        self.max_partitions = max_partitions
        self.max_batch_limit = max_batch_limit
        self.clock = clock
        self._topics: dict[str, Topic] = {}

    def __contains__(self, name: str) -> bool:
        return name in self._topics

    def __iter__(self) -> Iterator[Topic]:
        return iter(sorted(self._topics.values(), key=lambda t: t.name))

    def __len__(self) -> int:
        return len(self._topics)

    def load(self) -> None:
        """Open every topic found on disk and finish interrupted deletes."""
        self.root.mkdir(parents=True, exist_ok=True)
        for entry in sorted(self.root.iterdir()):
            if entry.name.startswith(".deleting-"):
                shutil.rmtree(entry, ignore_errors=True)
                continue
            meta_path = entry / META_FILE
            if not meta_path.is_file():
                continue
            try:
                meta = json.loads(meta_path.read_text())
                topic = self._open(
                    meta["name"], int(meta["partitions"]), dict(meta["config"])
                )
            except (OSError, ValueError, KeyError, TypeError, MQError) as e:
                log.warning("skipping topic directory %s: %s", entry, e)
                continue
            self._topics[topic.name] = topic
        log.info("loaded %d topic(s) from %s", len(self._topics), self.root)

    def _open(self, name: str, partitions: int, overrides: dict[str, str]) -> Topic:
        config = self.defaults.with_overrides(overrides)
        directory = self.root / name
        opened: list[Partition] = []
        try:
            for i in range(partitions):
                plog = PartitionLog.open(directory / str(i), config, clock=self.clock)
                opened.append(Partition(name, i, plog))
        except BaseException:
            for part in opened:
                part.log.close()
            raise
        return Topic(name, config, overrides, opened, directory)

    def create(
        self, name: str, partitions: int, overrides: Mapping[str, str] | None = None
    ) -> Topic:
        validate_topic_name(name)
        if name in self._topics:
            raise MQError(ErrorCode.TOPIC_ALREADY_EXISTS, f"topic {name!r} exists")
        if not 1 <= partitions <= self.max_partitions:
            raise MQError(
                ErrorCode.INVALID_PARTITIONS,
                f"partitions must be in [1, {self.max_partitions}]",
            )
        settings = dict(overrides or {})
        try:
            config = self.defaults.with_overrides(settings)
        except ConfigError as e:
            raise MQError(ErrorCode.INVALID_CONFIG, str(e)) from None
        limit = self.max_batch_limit
        if limit is not None and config.max_batch_bytes > limit:
            raise MQError(
                ErrorCode.INVALID_CONFIG,
                f"max_batch_bytes must be at most {limit} (the frame limit)",
            )
        directory = self.root / name
        directory.mkdir(parents=True, exist_ok=True)
        meta = {
            "name": name,
            "partitions": partitions,
            "config": settings,
            "created_ms": self.clock(),
        }
        _write_atomic(directory / META_FILE, json.dumps(meta, indent=2) + "\n")
        topic = self._open(name, partitions, settings)
        self._topics[name] = topic
        log.info("created topic %s with %d partition(s)", name, partitions)
        return topic

    async def delete(self, name: str) -> None:
        topic = self._topics.pop(name, None)
        if topic is None:
            raise MQError(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, f"no topic {name!r}")
        for part in topic.partitions:
            await part.close()
        trash = self.root / f".deleting-{name}-{time.monotonic_ns()}"
        os.rename(topic.directory, trash)
        await asyncio.to_thread(shutil.rmtree, trash, True)
        log.info("deleted topic %s", name)

    def get(self, name: str) -> Topic | None:
        return self._topics.get(name)

    def partition(self, topic: str, index: int) -> Partition:
        """The partition, or ``UNKNOWN_TOPIC_OR_PARTITION``."""
        found = self._topics.get(topic)
        if found is None or not 0 <= index < len(found.partitions):
            raise MQError(
                ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, f"no partition {topic}/{index}"
            )
        return found.partitions[index]

    async def maintain(self) -> None:
        for topic in list(self._topics.values()):
            for part in topic.partitions:
                try:
                    await part.maintain()
                except OSError as e:
                    log.warning(
                        "maintenance of %s/%d failed: %s", topic.name, part.index, e
                    )

    async def close(self) -> None:
        for topic in self._topics.values():
            for part in topic.partitions:
                with contextlib.suppress(OSError):
                    await part.close()
        self._topics.clear()


def _write_atomic(path: Path, text: str) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    dir_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)
