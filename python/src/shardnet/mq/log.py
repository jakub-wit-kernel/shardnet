# SPDX-License-Identifier: Apache-2.0
"""The log of one topic partition: an ordered list of segments.

Offsets are assigned here: an appended batch gets the current log end
offset as its base offset, and the log end offset moves past its last
record. Only the last ("active") segment receives appends; when it would
grow past ``segment_bytes`` a new segment is rolled, named after the
next offset.

Three offsets describe the log:

- ``log_start_offset``: the first offset still stored.
- ``log_end_offset``: the offset the next appended record will get.
- ``high_watermark``: records below it are visible to consumers.

The fsync policy decides when the high watermark moves. With ``always``
it trails the log end offset until :meth:`PartitionLog.flush` has made
the data durable, so consumers never see a record that a power loss
could take back. With ``interval`` and ``never`` it follows the log end
offset at once; ``interval`` flushes on a timer (see :meth:`flush_due`)
and ``never`` leaves write-back to the operating system, flushing only
on a clean close.

The log itself is synchronous and not thread-safe. Its owner serializes
appends, flushes, retention and closing; :meth:`flush` may then run in a
worker thread while the event loop keeps serving reads, which only use
``pread`` below the high watermark.

Opening a log recovers its active segment (see :mod:`.segment`), because
that is the only segment a crash can have left half-written.
"""

from __future__ import annotations

import bisect
import shutil
from dataclasses import dataclass, replace
from pathlib import Path

from shardnet.common.log import get_logger

from .clock import Clock, wall_ms
from .config import FsyncPolicy, TopicConfig
from .errors import ErrorCode, MQError
from .records import BatchHeader, read_header, verify_crc, with_base_offset
from .segment import Segment

__all__ = ["AppendResult", "PartitionLog"]

log = get_logger("mq.log")


@dataclass(frozen=True, slots=True)
class AppendResult:
    """Offsets assigned to an appended batch."""

    base_offset: int
    last_offset: int


class PartitionLog:
    """Segments of one partition. Use :meth:`open` to construct."""

    def __init__(
        self,
        directory: Path,
        config: TopicConfig,
        segments: list[Segment],
        clock: Clock,
    ) -> None:
        self.directory = directory
        self.config = config
        self.segments = segments
        self.clock = clock
        self.high_watermark = self.log_end_offset
        self.flushed_offset = self.log_end_offset
        self._last_flush = clock()
        # Segment age counts on the broker's clock from the first append
        # (or from opening, for data found on disk), not from record
        # timestamps, so a producer with a skewed clock cannot force a
        # roll on every batch.
        self._active_since: int | None = None if self.active.empty else clock()

    @classmethod
    def open(
        cls, directory: Path, config: TopicConfig, *, clock: Clock = wall_ms
    ) -> PartitionLog:
        """Open the log in ``directory``, creating it if needed."""
        directory.mkdir(parents=True, exist_ok=True)
        bases = sorted(
            int(p.stem)
            for p in directory.glob("*.log")
            if p.stem.isdigit() and len(p.stem) == 20
        )
        for orphan in directory.glob("*.index"):
            if not orphan.with_suffix(".log").exists():
                orphan.unlink()
        if not bases:
            bases = [0]
        segments: list[Segment] = []
        try:
            for i, base in enumerate(bases):
                segments.append(
                    Segment.open(
                        directory,
                        base,
                        index_interval_bytes=config.index_interval_bytes,
                        recover=i == len(bases) - 1,
                    )
                )
        except BaseException:
            for seg in segments:
                seg.close()
            raise
        return cls(directory, config, segments, clock)

    @property
    def active(self) -> Segment:
        return self.segments[-1]

    @property
    def log_start_offset(self) -> int:
        return self.segments[0].base_offset

    @property
    def log_end_offset(self) -> int:
        return self.active.next_offset

    @property
    def size(self) -> int:
        """Bytes stored across all segments."""
        return sum(seg.size for seg in self.segments)

    def validate(self, batch: bytes) -> BatchHeader:
        """Check that ``batch`` is one intact batch this log accepts."""
        header = read_header(batch)
        if header.size != len(batch):
            raise MQError(ErrorCode.CORRUPT_MESSAGE, "batch length does not match")
        if header.size > self.config.max_batch_bytes:
            raise MQError(
                ErrorCode.MESSAGE_TOO_LARGE,
                f"batch of {header.size} bytes exceeds "
                f"max_batch_bytes={self.config.max_batch_bytes}",
            )
        verify_crc(batch, header)
        return header

    def append(self, batch: bytes, header: BatchHeader | None = None) -> AppendResult:
        """Assign offsets to one batch and write it.

        ``header`` is the result of :meth:`validate` when the caller has
        already validated the batch; otherwise it is validated here.
        """
        if header is None:
            header = self.validate(batch)
        if self._should_roll(header.size):
            self.roll()
        base = self.log_end_offset
        if self.active.empty:
            self._active_since = self.clock()
        self.active.append(
            with_base_offset(batch, base), replace(header, base_offset=base)
        )
        if self.config.fsync is not FsyncPolicy.ALWAYS:
            self.high_watermark = self.log_end_offset
        return AppendResult(base, base + header.last_offset_delta)

    def _should_roll(self, incoming: int) -> bool:
        active = self.active
        if active.empty:
            return False
        if active.size + incoming > self.config.segment_bytes:
            return True
        age = self.config.segment_ms
        since = self._active_since
        return age is not None and since is not None and self.clock() - since >= age

    def apply_retention(self) -> int:
        """Delete whole old segments beyond the size or age limits.

        Size retention keeps at least ``retention_bytes``: a segment goes
        only if the log is still that large without it. Age retention
        drops a segment once its newest record is older than
        ``retention_age``. The active segment is never deleted, and
        neither is data consumers cannot see yet. Returns the number of
        segments deleted.
        """
        limit_bytes = self.config.retention_bytes
        limit_ms = self.config.retention_ms
        now = self.clock()
        total = self.size
        deleted = 0
        while len(self.segments) > 1:
            oldest = self.segments[0]
            if oldest.next_offset > self.high_watermark:
                break
            too_big = limit_bytes is not None and total - oldest.size >= limit_bytes
            too_old = limit_ms is not None and now - oldest.max_timestamp >= limit_ms
            if not (too_big or too_old or oldest.empty):
                break
            total -= oldest.size
            self.segments.pop(0)
            oldest.delete()
            deleted += 1
        if deleted:
            log.info(
                "%s: retention deleted %d segment(s), log now starts at %d",
                self.directory,
                deleted,
                self.log_start_offset,
            )
        return deleted

    def roll(self) -> Segment:
        """Start a new active segment at the log end offset."""
        if self.config.fsync is not FsyncPolicy.NEVER:
            # Only the active segment is CRC-checked on recovery, so a
            # segment must be durable before it stops being active.
            self.active.flush()
        seg = Segment.open(
            self.directory,
            self.log_end_offset,
            index_interval_bytes=self.config.index_interval_bytes,
        )
        self.segments.append(seg)
        log.debug("%s: rolled segment %d", self.directory, seg.base_offset)
        return seg

    def read(self, offset: int, max_bytes: int, *, min_one: bool = True) -> bytes:
        """Whole batches from ``offset`` up to the high watermark.

        Raises ``OFFSET_OUT_OF_RANGE`` for offsets outside
        ``[log_start_offset, high_watermark]``; reading exactly at the high
        watermark returns nothing.
        """
        if not self.log_start_offset <= offset <= self.high_watermark:
            raise MQError(
                ErrorCode.OFFSET_OUT_OF_RANGE,
                f"offset {offset} not in [{self.log_start_offset}, "
                f"{self.high_watermark}]",
            )
        bases = [seg.base_offset for seg in self.segments]
        i = bisect.bisect_right(bases, offset) - 1
        for seg in self.segments[i:]:
            data = seg.read(
                max(offset, seg.base_offset),
                max_bytes,
                self.high_watermark,
                min_one=min_one,
            )
            if data:
                return data
        return b""

    def offset_for_timestamp(self, timestamp: int) -> int:
        """First visible offset whose record timestamp is >= ``timestamp``.

        Returns the high watermark when no stored record is that new.
        """
        for seg in self.segments:
            found = seg.offset_for_timestamp(timestamp, self.high_watermark)
            if found is not None:
                return found
        return self.high_watermark

    @property
    def dirty(self) -> bool:
        """Whether some appended data has not been flushed yet."""
        return self.flushed_offset < self.log_end_offset

    def flush(self) -> int:
        """fsync every segment; return the offset now durable.

        Under the ``always`` policy this also advances the high watermark.
        """
        target = self.log_end_offset
        for seg in self.segments:
            seg.flush()
        self.flushed_offset = target
        self._last_flush = self.clock()
        if self.config.fsync is FsyncPolicy.ALWAYS:
            self.high_watermark = max(self.high_watermark, target)
        return target

    def flush_due(self) -> bool:
        """Whether the ``interval`` policy wants a flush now."""
        return (
            self.config.fsync is FsyncPolicy.INTERVAL
            and self.dirty
            and self.clock() - self._last_flush >= self.config.fsync_interval_ms
        )

    def close(self) -> None:
        """Flush and close every segment."""
        try:
            self.flush()
        finally:
            for seg in self.segments:
                seg.close()

    def delete(self) -> None:
        """Close the log and remove its directory."""
        for seg in self.segments:
            seg.close()
        shutil.rmtree(self.directory, ignore_errors=True)
