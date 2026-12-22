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


class FakeClock:
    def __init__(self, now: int = 0) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


def test_rolls_segments_by_age(tmp_path: Path) -> None:
    clock = FakeClock(10_000)
    cfg = SMALL.with_overrides({"segment_age": "5s"})
    plog = PartitionLog.open(tmp_path, cfg, clock=clock)
    plog.append(make_batch(b"a", ts=0))
    clock.now = 14_999
    plog.append(make_batch(b"b", ts=0))
    assert len(plog.segments) == 1
    clock.now = 15_000
    plog.append(make_batch(b"c", ts=0))
    assert [s.base_offset for s in plog.segments] == [0, 2]
    clock.now = 19_999
    plog.append(make_batch(b"d", ts=0))
    assert len(plog.segments) == 2
    plog.close()
    clock.now = 30_000
    again = PartitionLog.open(tmp_path, cfg, clock=clock)
    clock.now = 34_999
    again.append(make_batch(b"e", ts=0))
    assert len(again.segments) == 2
    clock.now = 35_000
    again.append(make_batch(b"f", ts=0))
    assert len(again.segments) == 3
    again.close()


def test_size_retention_keeps_at_least_the_limit(tmp_path: Path) -> None:
    cfg = SMALL.with_overrides({"retention_bytes": "2KiB", "retention_age": "none"})
    plog = PartitionLog.open(tmp_path, cfg)
    for i in range(60):
        plog.append(make_batch(str(i).encode() * 30))
    before = len(plog.segments)
    deleted = plog.apply_retention()
    assert deleted > 0
    assert len(plog.segments) == before - deleted
    assert plog.size >= 2048
    assert plog.size - plog.segments[0].size < 2048
    assert plog.log_start_offset == plog.segments[0].base_offset > 0
    with pytest.raises(MQError):
        plog.read(0, 100)
    assert all_values(plog, plog.log_start_offset)[-1][0] == 59
    assert plog.apply_retention() == 0
    plog.close()


def test_age_retention_deletes_old_segments_but_not_the_active(
    tmp_path: Path,
) -> None:
    clock = FakeClock(0)
    cfg = SMALL.with_overrides({"retention_age": "60s"})
    plog = PartitionLog.open(tmp_path, cfg, clock=clock)
    for i in range(30):
        plog.append(make_batch(str(i).encode() * 30, ts=i * 1000))
    clock.now = 60_000 + plog.segments[1].max_timestamp
    deleted = plog.apply_retention()
    assert deleted == 2
    clock.now = 10**9
    plog.apply_retention()
    assert len(plog.segments) == 1
    assert plog.log_start_offset == plog.active.base_offset
    plog.close()


def test_retention_survives_reopen(tmp_path: Path) -> None:
    cfg = SMALL.with_overrides({"retention_bytes": "1KiB"})
    plog = PartitionLog.open(tmp_path, cfg)
    for i in range(40):
        plog.append(make_batch(str(i).encode() * 30))
    plog.apply_retention()
    start = plog.log_start_offset
    plog.close()
    again = PartitionLog.open(tmp_path, cfg)
    assert again.log_start_offset == start
    assert again.log_end_offset == 40
    again.close()


def test_always_policy_holds_high_watermark_until_flush(tmp_path: Path) -> None:
    cfg = SMALL.with_overrides({"fsync": "always"})
    plog = PartitionLog.open(tmp_path, cfg)
    plog.append(make_batch(b"a", b"b"))
    assert plog.log_end_offset == 2
    assert plog.high_watermark == 0
    assert plog.read(0, 100) == b""
    assert plog.dirty
    assert plog.flush() == 2
    assert plog.high_watermark == 2
    assert not plog.dirty
    assert all_values(plog) == [(0, b"a"), (1, b"b")]
    plog.close()


@pytest.mark.parametrize("policy", ["interval", "never"])
def test_lazy_policies_expose_data_immediately(tmp_path: Path, policy: str) -> None:
    plog = PartitionLog.open(tmp_path, SMALL.with_overrides({"fsync": policy}))
    plog.append(make_batch(b"a"))
    assert plog.high_watermark == 1
    assert plog.dirty
    plog.close()


def test_interval_policy_reports_when_a_flush_is_due(tmp_path: Path) -> None:
    clock = FakeClock(0)
    cfg = SMALL.with_overrides({"fsync": "interval", "fsync_interval": "100ms"})
    plog = PartitionLog.open(tmp_path, cfg, clock=clock)
    assert not plog.flush_due()
    plog.append(make_batch(b"a"))
    clock.now = 99
    assert not plog.flush_due()
    clock.now = 100
    assert plog.flush_due()
    plog.flush()
    assert not plog.flush_due()
    never = PartitionLog.open(tmp_path / "n", SMALL.with_overrides({"fsync": "never"}))
    never.append(make_batch(b"a"))
    clock.now = 10**6
    assert not never.flush_due()
    never.close()
    plog.close()


def test_close_flushes_so_reopen_sees_everything(tmp_path: Path) -> None:
    cfg = SMALL.with_overrides({"fsync": "always"})
    plog = PartitionLog.open(tmp_path, cfg)
    plog.append(make_batch(b"a"))
    plog.close()
    again = PartitionLog.open(tmp_path, cfg)
    assert again.high_watermark == again.log_end_offset == 1
    again.close()


def test_offset_for_timestamp(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    for i in range(30):
        recs = [(None, b"x" * 20, [], i * 100), (None, b"y" * 20, [], i * 100 + 50)]
        plog.append(build_batch(recs))
    assert len(plog.segments) > 1
    assert plog.offset_for_timestamp(0) == 0
    assert plog.offset_for_timestamp(50) == 1
    assert plog.offset_for_timestamp(51) == 2
    assert plog.offset_for_timestamp(1720) == 35
    assert plog.offset_for_timestamp(2950) == 59
    assert plog.offset_for_timestamp(10**9) == plog.high_watermark == 60
    plog.close()


def test_offset_for_timestamp_ignores_unexposed_records(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL.with_overrides({"fsync": "always"}))
    plog.append(make_batch(b"a", ts=500))
    assert plog.offset_for_timestamp(100) == 0 == plog.high_watermark
    plog.flush()
    assert plog.offset_for_timestamp(100) == 0
    plog.append(make_batch(b"b", ts=900))
    assert plog.offset_for_timestamp(800) == 1
    plog.close()


def test_validate_then_append(tmp_path: Path) -> None:
    plog = PartitionLog.open(tmp_path, SMALL)
    batch = make_batch(b"a", b"b")
    header = plog.validate(batch)
    assert header.record_count == 2
    assert plog.append(batch, header).last_offset == 1
    plog.close()
