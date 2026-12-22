# SPDX-License-Identifier: Apache-2.0
"""Sparse offset index for one log segment.

The index maps a few offsets of a segment to their byte positions in the
segment file: one entry roughly every ``index_interval_bytes`` of log
data. A read for offset ``o`` finds the greatest indexed offset ``<= o``
by binary search, then scans forward at most one interval of batches.

On disk an index is a flat array of 8-byte entries, each a big-endian
``uint32`` offset relative to the segment's base offset and a ``uint32``
byte position. Entries are strictly increasing in both fields, which is
what :meth:`OffsetIndex.load` checks before trusting a file; an index
that fails the check is rebuilt from the log.
"""

from __future__ import annotations

import bisect
import os
import struct
from array import array
from pathlib import Path

__all__ = ["ENTRY_SIZE", "IndexCorruptError", "OffsetIndex"]

_ENTRY = struct.Struct(">II")
ENTRY_SIZE = _ENTRY.size


class IndexCorruptError(Exception):
    """An index file is malformed and must be rebuilt from its segment."""


class OffsetIndex:
    """In-memory sparse index backed by an append-only file."""

    def __init__(self, path: Path, base_offset: int) -> None:
        self.path = path
        self.base_offset = base_offset
        self._offsets = array("Q")
        self._positions = array("Q")
        self._fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        self._dirty = False

    def __len__(self) -> int:
        return len(self._offsets)

    @property
    def last_offset(self) -> int | None:
        return self._offsets[-1] if self._offsets else None

    def load(self, log_size: int) -> None:
        """Read entries from the file, validating them against ``log_size``.

        Raises :class:`IndexCorruptError` if the file is torn, unordered or
        points past the end of the log.
        """
        size = os.fstat(self._fd).st_size
        if size % ENTRY_SIZE:
            raise IndexCorruptError(f"{self.path}: size {size} is not whole entries")
        data = os.pread(self._fd, size, 0)
        offsets = array("Q")
        positions = array("Q")
        for rel, pos in _ENTRY.iter_unpack(data):
            if offsets and (
                self.base_offset + rel <= offsets[-1] or pos <= positions[-1]
            ):
                raise IndexCorruptError(f"{self.path}: entries are not increasing")
            if pos >= log_size:
                raise IndexCorruptError(f"{self.path}: position {pos} beyond the log")
            offsets.append(self.base_offset + rel)
            positions.append(pos)
        self._offsets = offsets
        self._positions = positions

    def append(self, offset: int, position: int) -> None:
        """Index the batch starting at ``position`` whose first offset is ``offset``."""
        if self._offsets and (
            offset <= self._offsets[-1] or position <= self._positions[-1]
        ):
            raise ValueError("index entries must be strictly increasing")
        rel = offset - self.base_offset
        if not 0 <= rel <= 0xFFFFFFFF or position > 0xFFFFFFFF:
            raise ValueError("index entry does not fit 32 bits")
        os.write(self._fd, _ENTRY.pack(rel, position))
        self._offsets.append(offset)
        self._positions.append(position)
        self._dirty = True

    def lookup(self, offset: int) -> tuple[int, int]:
        """Greatest indexed ``(offset, position) <= offset``, or the segment start."""
        i = bisect.bisect_right(self._offsets, offset)
        if i == 0:
            return self.base_offset, 0
        return self._offsets[i - 1], self._positions[i - 1]

    def truncate_to(self, position: int) -> None:
        """Drop entries at or beyond ``position`` (the log was truncated there)."""
        keep = bisect.bisect_left(self._positions, position)
        if keep == len(self._positions):
            return
        del self._offsets[keep:]
        del self._positions[keep:]
        os.ftruncate(self._fd, keep * ENTRY_SIZE)
        self._dirty = True

    def reset(self) -> None:
        """Forget every entry, before rebuilding the index from the log."""
        self._offsets = array("Q")
        self._positions = array("Q")
        os.ftruncate(self._fd, 0)
        self._dirty = True

    def flush(self) -> None:
        if self._dirty:
            os.fsync(self._fd)
            self._dirty = False

    def close(self) -> None:
        if self._fd >= 0:
            os.close(self._fd)
            self._fd = -1
