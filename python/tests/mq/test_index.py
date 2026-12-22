# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import struct
from collections.abc import Iterator
from pathlib import Path

import pytest

from shardnet.mq.index import ENTRY_SIZE, IndexCorruptError, OffsetIndex


@pytest.fixture
def index(tmp_path: Path) -> Iterator[OffsetIndex]:
    idx = OffsetIndex(tmp_path / "00000000000000000100.index", 100)
    yield idx
    idx.close()


def test_lookup_on_empty_index_returns_segment_start(index: OffsetIndex) -> None:
    assert index.lookup(150) == (100, 0)
    assert index.last_offset is None


def test_lookup_finds_greatest_entry_not_above_target(index: OffsetIndex) -> None:
    for offset, pos in [(110, 4096), (125, 8200), (140, 12400)]:
        index.append(offset, pos)
    assert index.lookup(100) == (100, 0)
    assert index.lookup(109) == (100, 0)
    assert index.lookup(110) == (110, 4096)
    assert index.lookup(139) == (125, 8200)
    assert index.lookup(10_000) == (140, 12400)
    assert len(index) == 3


def test_entries_must_increase(index: OffsetIndex) -> None:
    index.append(110, 4096)
    with pytest.raises(ValueError, match="increasing"):
        index.append(110, 5000)
    with pytest.raises(ValueError, match="increasing"):
        index.append(120, 4096)


def test_relative_offset_must_fit(index: OffsetIndex) -> None:
    with pytest.raises(ValueError, match="32 bits"):
        index.append(100 + 2**32, 10)


def test_persist_and_load(tmp_path: Path, index: OffsetIndex) -> None:
    index.append(110, 4096)
    index.append(125, 8200)
    index.flush()
    again = OffsetIndex(index.path, 100)
    again.load(log_size=9000)
    assert again.lookup(130) == (125, 8200)
    again.close()


def test_truncate_drops_entries_at_and_after_position(index: OffsetIndex) -> None:
    for offset, pos in [(110, 4096), (125, 8200), (140, 12400)]:
        index.append(offset, pos)
    index.truncate_to(8200)
    assert index.lookup(500) == (110, 4096)
    assert index.path.stat().st_size == ENTRY_SIZE
    index.truncate_to(100_000)
    assert len(index) == 1


def test_reset(index: OffsetIndex) -> None:
    index.append(110, 4096)
    index.reset()
    assert len(index) == 0
    assert index.path.stat().st_size == 0


def _write(path: Path, entries: list[tuple[int, int]], extra: bytes = b"") -> None:
    path.write_bytes(b"".join(struct.pack(">II", *e) for e in entries) + extra)


@pytest.mark.parametrize(
    ("entries", "extra", "log_size", "message"),
    [
        ([(1, 10)], b"\x00", 100, "whole entries"),
        ([(5, 10), (3, 20)], b"", 100, "increasing"),
        ([(5, 10), (6, 10)], b"", 100, "increasing"),
        ([(5, 10), (6, 200)], b"", 100, "beyond"),
    ],
)
def test_load_rejects_bad_files(
    tmp_path: Path,
    entries: list[tuple[int, int]],
    extra: bytes,
    log_size: int,
    message: str,
) -> None:
    path = tmp_path / "x.index"
    _write(path, entries, extra)
    idx = OffsetIndex(path, 0)
    with pytest.raises(IndexCorruptError, match=message):
        idx.load(log_size)
    idx.close()
