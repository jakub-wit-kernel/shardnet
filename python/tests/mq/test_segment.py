# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from pathlib import Path

import pytest

from shardnet.mq.records import (
    build_batch,
    iter_batches,
    read_header,
    with_base_offset,
)
from shardnet.mq.segment import Segment, segment_name


def batch(base: int, n: int = 1, ts: int = 1000, size: int = 10) -> bytes:
    recs = [
        (None, f"{base + i}".encode().ljust(size, b"."), [], ts + i) for i in range(n)
    ]
    return with_base_offset(build_batch(recs), base)


def fill(seg: Segment, count: int, per_batch: int = 2) -> list[bytes]:
    out = []
    offset = seg.next_offset
    for _ in range(count):
        data = batch(offset, per_batch)
        seg.append(data, read_header(data))
        out.append(data)
        offset += per_batch
    return out


def offsets(data: bytes) -> list[int]:
    return [h.base_offset for h, _ in iter_batches(data)]


def test_segment_name_is_zero_padded() -> None:
    assert segment_name(42) == "00000000000000000042"


def test_append_and_read_back(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 10, index_interval_bytes=100)
    written = fill(seg, 20)
    assert seg.next_offset == 50
    assert seg.size == sum(len(b) for b in written)
    assert len(seg.index) > 3
    data = seg.read(10, 1 << 20, max_offset=50)
    assert data == b"".join(written)
    seg.close()


def test_read_starts_at_batch_containing_offset(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0, index_interval_bytes=64)
    written = fill(seg, 10)
    for target in range(20):
        data = seg.read(target, 1 << 20, max_offset=20)
        assert offsets(data)[0] == target - target % 2
        assert data == b"".join(written[target // 2 :])
    assert seg.read(20, 1 << 20, max_offset=20) == b""
    seg.close()


def test_read_respects_max_bytes_and_max_offset(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0)
    written = fill(seg, 5)
    size = len(written[0])
    assert offsets(seg.read(0, size * 2 + 1, max_offset=100)) == [0, 2]
    assert offsets(seg.read(0, 1, max_offset=100)) == [0]
    assert seg.read(0, 1, max_offset=100, min_one=False) == b""
    assert offsets(seg.read(0, 1 << 20, max_offset=6)) == [0, 2, 4]
    seg.close()


def test_append_rejects_offset_gap(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0)
    data = batch(5)
    with pytest.raises(ValueError, match="next offset 0"):
        seg.append(data, read_header(data))
    seg.close()


def test_reopen_restores_state_and_index(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0, index_interval_bytes=100)
    written = fill(seg, 10)
    entries = len(seg.index)
    seg.flush()
    seg.close()
    again = Segment.open(tmp_path, 0, index_interval_bytes=100)
    assert again.next_offset == 20
    assert again.first_timestamp == 1000
    assert again.max_timestamp == 1001
    assert len(again.index) == entries
    assert again.read(7, 1 << 20, max_offset=20) == b"".join(written[3:])
    again.close()


def test_recover_truncates_garbage_tail(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0, index_interval_bytes=64)
    written = fill(seg, 6)
    seg.close()
    with seg.log_path.open("ab") as f:
        f.write(b"\xde\xad\xbe\xef" * 30)
    again = Segment.open(tmp_path, 0, index_interval_bytes=64, recover=True)
    assert again.size == sum(len(b) for b in written)
    assert again.next_offset == 12
    assert again.log_path.stat().st_size == again.size
    more = batch(12)
    again.append(more, read_header(more))
    assert offsets(again.read(0, 1 << 20, max_offset=100))[-1] == 12
    again.close()


def test_recover_truncates_torn_last_batch(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0)
    written = fill(seg, 4)
    seg.close()
    full = sum(len(b) for b in written)
    with seg.log_path.open("r+b") as f:
        f.truncate(full - 5)
    again = Segment.open(tmp_path, 0, recover=True)
    assert again.size == full - len(written[-1])
    assert again.next_offset == 6
    again.close()


def test_recover_cuts_at_first_corrupt_crc(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0, index_interval_bytes=1)
    written = fill(seg, 5)
    seg.close()
    corrupt_at = len(written[0]) + len(written[1]) + 50
    raw = bytearray(seg.log_path.read_bytes())
    raw[corrupt_at] ^= 0xFF
    seg.log_path.write_bytes(bytes(raw))
    again = Segment.open(tmp_path, 0, index_interval_bytes=1, recover=True)
    assert again.next_offset == 4
    assert again.size == len(written[0]) + len(written[1])
    assert again.index.lookup(100)[1] < again.size
    again.close()


def test_scan_without_recover_stops_at_offset_gap(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0)
    fill(seg, 2)
    seg.close()
    with seg.log_path.open("ab") as f:
        f.write(batch(100))
    again = Segment.open(tmp_path, 0, recover=True)
    assert again.next_offset == 4
    again.close()


def test_corrupt_index_is_rebuilt_on_open(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0, index_interval_bytes=64)
    written = fill(seg, 10)
    seg.close()
    seg.index.path.write_bytes(b"\x00\x00\x00\x09\xff\xff\xff\xff")
    again = Segment.open(tmp_path, 0, index_interval_bytes=64)
    assert len(again.index) > 0
    assert again.read(15, 1 << 20, max_offset=20) == b"".join(written[7:])
    again.close()


def test_delete_removes_files(tmp_path: Path) -> None:
    seg = Segment.open(tmp_path, 0)
    fill(seg, 1)
    seg.delete()
    assert list(tmp_path.iterdir()) == []
