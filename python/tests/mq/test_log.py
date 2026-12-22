# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from pathlib import Path

import pytest

from shardnet.mq.config import TopicConfig
from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.log import PartitionLog
from shardnet.mq.records import build_batch, decode_batch, iter_batches

SMALL = TopicConfig(segment_bytes=1024, max_batch_bytes=512, index_interval_bytes=128)


def make_batch(*values: bytes, ts: int = 1000) -> bytes:
    return build_batch([(None, v, [], ts) for v in values])


def all_values(plog: PartitionLog, start: int = 0) -> list[tuple[int, bytes]]:
    out: list[tuple[int, bytes]] = []
    offset = start
    while offset < plog.high_watermark:
        data = plog.read(offset, 1 << 20)
        for _, view in iter_batches(data):
            for rec in decode_batch(view):
                if rec.offset >= offset:
                    assert rec.value is not None
                    out.append((rec.offset, rec.value))
        offset = out[-1][0] + 1
    return out


def test_offsets_are_assigned_contiguously(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    assert (plog.log_start_offset, plog.log_end_offset) == (0, 0)
    first = plog.append(make_batch(b"a", b"b", b"c"))
    second = plog.append(make_batch(b"d"))
    assert (first.base_offset, first.last_offset) == (0, 2)
    assert (second.base_offset, second.last_offset) == (3, 3)
    assert plog.log_end_offset == plog.high_watermark == 4
    assert all_values(plog) == [(0, b"a"), (1, b"b"), (2, b"c"), (3, b"d")]
    plog.close()


def test_rolls_segments_by_size(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    for i in range(40):
        plog.append(make_batch(f"value-{i:03d}".encode() * 4))
    assert len(plog.segments) > 3
    bases = [seg.base_offset for seg in plog.segments]
    assert bases == sorted(bases)
    assert all(seg.size <= SMALL.segment_bytes for seg in plog.segments)
    assert [v for _, v in all_values(plog)] == [
        f"value-{i:03d}".encode() * 4 for i in range(40)
    ]
    assert all_values(plog, 17)[0] == (17, b"value-017" * 4)
    plog.close()


def test_reopen_keeps_every_record(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    for i in range(30):
        plog.append(make_batch(str(i).encode() * 20))
    segments = len(plog.segments)
    plog.close()
    again = PartitionLog.open(tmp_path, SMALL)
    assert len(again.segments) == segments
    assert again.log_end_offset == again.high_watermark == 30
    assert again.append(make_batch(b"next")).base_offset == 30
    assert len(all_values(again)) == 31
    again.close()


def test_reopen_recovers_garbage_in_active_segment(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    for i in range(30):
        plog.append(make_batch(str(i).encode() * 20))
    active = plog.active.log_path
    plog.close()
    with active.open("ab") as f:
        f.write(b"\x00\x00\x00\x00\x00\x00\x00\x1e\x00\x00\x00\x40garbage")
    again = PartitionLog.open(tmp_path, SMALL)
    assert again.log_end_offset == 30
    assert again.append(make_batch(b"after")).base_offset == 30
    assert all_values(again)[-1] == (30, b"after")
    again.close()


def test_damaged_closed_segment_is_recovered(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    for i in range(30):
        plog.append(make_batch(str(i).encode() * 20))
    first = plog.segments[0]
    plog.close()
    with first.log_path.open("r+b") as f:
        f.truncate(first.size - 3)
    again = PartitionLog.open(tmp_path, SMALL)
    assert again.segments[0].next_offset == first.next_offset - 1
    again.close()


def test_read_out_of_range(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    plog.append(make_batch(b"a"))
    assert plog.read(1, 100) == b""
    with pytest.raises(MQError) as info:
        plog.read(2, 100)
    assert info.value.code is ErrorCode.OFFSET_OUT_OF_RANGE
    with pytest.raises(MQError):
        plog.read(-1, 100)
    plog.close()


def test_append_validation(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    with pytest.raises(MQError) as info:
        plog.append(make_batch(b"x" * 600))
    assert info.value.code is ErrorCode.MESSAGE_TOO_LARGE
    good = make_batch(b"y")
    with pytest.raises(MQError, match="length"):
        plog.append(good + b"\x00")
    damaged = bytearray(good)
    damaged[-1] ^= 1
    with pytest.raises(MQError, match="CRC"):
        plog.append(bytes(damaged))
    assert plog.log_end_offset == 0
    plog.close()


def test_orphan_index_files_are_removed(tmp_path: Path) -> None:
    (tmp_path / "00000000000000000099.index").write_bytes(b"")
    plog = PartitionLog.open(tmp_path, SMALL)
    assert not (tmp_path / "00000000000000000099.index").exists()
    plog.close()


def test_delete_removes_directory(tmp_path: Path) -> None:
    directory = tmp_path / "p0"
    plog = PartitionLog.open(directory, SMALL)
    plog.append(make_batch(b"a"))
    plog.delete()
    assert not directory.exists()
