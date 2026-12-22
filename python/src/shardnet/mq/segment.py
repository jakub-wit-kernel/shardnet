# SPDX-License-Identifier: Apache-2.0
"""One log segment: an append-only file of record batches plus its index.

A segment is named after the first offset it may contain
(``00000000000000000042.log`` and ``.index``). Batches are appended
whole; the segment never rewrites data except to cut off a damaged tail
during recovery.

Opening a segment walks its batch headers to learn the next offset and
the newest timestamp (needed for retention) and to check that offsets
are contiguous. ``recover=True`` additionally verifies every batch CRC,
truncates the file at the first torn or corrupt batch and rebuilds the
index from what survives. The partition log recovers its active (last)
segment this way, because that is the only one a crash can have left
half-written.
"""

from __future__ import annotations

import os
import zlib
from pathlib import Path

from shardnet.common.log import get_logger

from .errors import MQError
from .index import IndexCorruptError, OffsetIndex
from .records import BATCH_HEADER_SIZE, BatchHeader, decode_batch, read_header

__all__ = ["Segment", "segment_name"]

log = get_logger("mq.segment")

_CRC_START = 16


def segment_name(base_offset: int) -> str:
    """Zero-padded so that lexical order is offset order."""
    return f"{base_offset:020d}"


class Segment:
    """An open segment. Use :meth:`open` rather than the constructor."""

    def __init__(self, directory: Path, base_offset: int, index_interval_bytes: int):
        name = segment_name(base_offset)
        self.base_offset = base_offset
        self.log_path = directory / f"{name}.log"
        self.index_interval_bytes = index_interval_bytes
        self._fd = os.open(self.log_path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        self.index = OffsetIndex(directory / f"{name}.index", base_offset)
        self.size = os.fstat(self._fd).st_size
        self.next_offset = base_offset
        self.first_timestamp: int | None = None
        self.max_timestamp = -1
        self._since_index = 0
        self._dirty = False

    @classmethod
    def open(
        cls,
        directory: Path,
        base_offset: int,
        *,
        index_interval_bytes: int = 4096,
        recover: bool = False,
    ) -> Segment:
        """Open (creating if needed) the segment starting at ``base_offset``."""
        seg = cls(directory, base_offset, index_interval_bytes)
        try:
            if recover:
                seg.recover()
            elif seg._scan(verify=False) != seg.size:
                # A closed segment that does not parse to its end was not
                # flushed before a crash; treat it like an active one.
                log.warning("%s: damaged closed segment", seg.log_path.name)
                seg.recover()
            else:
                try:
                    seg.index.load(seg.size)
                except IndexCorruptError as e:
                    log.warning("rebuilding index: %s", e)
                    seg.recover()
        except BaseException:
            seg.close()
            raise
        return seg

    @property
    def last_offset(self) -> int:
        return self.next_offset - 1

    @property
    def empty(self) -> bool:
        return self.size == 0

    def _header_at(self, pos: int) -> BatchHeader:
        return read_header(os.pread(self._fd, BATCH_HEADER_SIZE, pos))

    def _scan(self, *, verify: bool) -> int:
        """Walk every batch; return the position where valid data ends.

        Updates the next offset and timestamps from the batches seen. With
        ``verify`` it also checks CRCs and re-indexes the batches.
        """
        pos = 0
        self.next_offset = self.base_offset
        self.first_timestamp = None
        self.max_timestamp = -1
        self._since_index = 0
        while pos < self.size:
            try:
                header = self._header_at(pos)
            except MQError as e:
                log.debug("%s: %s at position %d", self.log_path.name, e, pos)
                break
            if header.base_offset != self.next_offset:
                log.warning(
                    "%s: batch at position %d has offset %d, expected %d",
                    self.log_path.name,
                    pos,
                    header.base_offset,
                    self.next_offset,
                )
                break
            if pos + header.size > self.size:
                break
            if verify:
                body = os.pread(self._fd, header.size - _CRC_START, pos + _CRC_START)
                if zlib.crc32(body) != header.crc:
                    log.warning(
                        "%s: CRC mismatch at position %d", self.log_path.name, pos
                    )
                    break
                self._maybe_index(header, pos)
            self._account(header)
            pos += header.size
        return pos

    def recover(self) -> int:
        """Verify every batch, cut off a damaged tail and rebuild the index.

        Returns the number of bytes truncated.
        """
        self.index.reset()
        valid = self._scan(verify=True)
        truncated = self.size - valid
        if truncated:
            log.warning(
                "%s: truncating %d bytes of torn or corrupt data at position %d",
                self.log_path.name,
                truncated,
                valid,
            )
            os.ftruncate(self._fd, valid)
            self.size = valid
            os.fsync(self._fd)
        self.index.flush()
        return truncated

    def _maybe_index(self, header: BatchHeader, pos: int) -> None:
        # The first batch is implicitly indexed at position 0; after that,
        # one entry per index interval bounds the forward scan of a read.
        if self._since_index >= self.index_interval_bytes:
            self.index.append(header.base_offset, pos)
            self._since_index = 0
        self._since_index += header.size

    def _account(self, header: BatchHeader) -> None:
        self.next_offset = header.next_offset
        if self.first_timestamp is None:
            self.first_timestamp = header.first_timestamp
        self.max_timestamp = max(self.max_timestamp, header.max_timestamp)

    def append(self, batch: bytes, header: BatchHeader) -> None:
        """Write a batch whose offsets were assigned by the caller."""
        if header.base_offset != self.next_offset:
            raise ValueError(
                f"batch offset {header.base_offset} != next offset {self.next_offset}"
            )
        pos = self.size
        self._maybe_index(header, pos)
        view = memoryview(batch)
        while view:
            written = os.write(self._fd, view)
            view = view[written:]
        self.size += len(batch)
        self._account(header)
        self._dirty = True

    def read(
        self, offset: int, max_bytes: int, max_offset: int, *, min_one: bool = True
    ) -> bytes:
        """Whole batches from the one containing ``offset``.

        Stops before ``max_bytes`` would be exceeded and before any batch
        starting at or beyond ``max_offset``. With ``min_one`` the first
        batch is returned even if it alone exceeds ``max_bytes``, so a
        consumer can always make progress.
        """
        _, pos = self.index.lookup(offset)
        while pos < self.size:
            header = self._header_at(pos)
            if header.next_offset > offset:
                break
            pos += header.size
        start = end = pos
        while end < self.size:
            header = self._header_at(end)
            if header.base_offset >= max_offset:
                break
            if end + header.size - start > max_bytes and (end > start or not min_one):
                break
            end += header.size
        return os.pread(self._fd, end - start, start) if end > start else b""

    def offset_for_timestamp(self, timestamp: int, max_offset: int) -> int | None:
        """First offset below ``max_offset`` with a timestamp >= ``timestamp``.

        Batch headers carry their newest timestamp, so only the first
        batch that qualifies has to be decoded.
        """
        if self.max_timestamp < timestamp:
            return None
        pos = 0
        while pos < self.size:
            header = self._header_at(pos)
            if header.base_offset >= max_offset:
                return None
            if header.max_timestamp >= timestamp:
                data = os.pread(self._fd, header.size, pos)
                for record in decode_batch(data):
                    if record.timestamp >= timestamp and record.offset < max_offset:
                        return record.offset
            pos += header.size
        return None

    def flush(self) -> None:
        """fsync the log and index if anything was written since the last flush."""
        if self._dirty:
            os.fsync(self._fd)
            self._dirty = False
        self.index.flush()

    def close(self) -> None:
        if self._fd >= 0:
            os.close(self._fd)
            self._fd = -1
        self.index.close()

    def delete(self) -> None:
        """Close and remove both files."""
        self.close()
        for path in (self.log_path, self.index.path):
            path.unlink(missing_ok=True)

    def __repr__(self) -> str:
        return (
            f"Segment(base={self.base_offset}, next={self.next_offset}, "
            f"size={self.size})"
        )
