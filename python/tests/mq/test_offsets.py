# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from pathlib import Path

from shardnet.mq.offsets import CommittedOffset, OffsetStore


def open_store(path: Path, **kwargs: object) -> OffsetStore:
    store = OffsetStore(path, clock=lambda: 1234, **kwargs)  # type: ignore[arg-type]
    store.open()
    return store


def test_commit_and_get(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    assert store.get("g", "t", 0) is None
    store.commit("g", [("t", 0, 10, "m"), ("t", 1, 20, None)])
    assert store.get("g", "t", 0) == CommittedOffset(10, "m", 1234)
    assert store.group_offsets("g") == {
        ("t", 0): CommittedOffset(10, "m", 1234),
        ("t", 1): CommittedOffset(20, None, 1234),
    }
    assert store.groups() == {"g"}
    store.close()


def test_latest_commit_wins_across_restart(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    for offset in range(5):
        store.commit("g", [("t", 0, offset, None)])
    store.commit("h", [("t", 0, 99, None)])
    store.close()
    again = open_store(tmp_path)
    assert again.get("g", "t", 0) is not None
    assert again.get("g", "t", 0).offset == 4  # type: ignore[union-attr]
    assert again.get("h", "t", 0).offset == 99  # type: ignore[union-attr]
    assert again.entries == 6
    again.close()


def test_delete_topic_and_group_survive_restart(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    store.commit("g", [("a", 0, 1, None), ("b", 0, 2, None)])
    store.commit("h", [("a", 0, 3, None)])
    store.delete_topic("a")
    store.delete_group("g")
    store.close()
    again = open_store(tmp_path)
    assert again.groups() == set()
    again.close()


def test_torn_tail_is_truncated(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    store.commit("g", [("t", 0, 1, None)])
    store.commit("g", [("t", 0, 2, None)])
    store.close()
    path = tmp_path / "offsets.log"
    data = path.read_bytes()
    path.write_bytes(data[:-3])
    again = open_store(tmp_path)
    assert again.get("g", "t", 0).offset == 1  # type: ignore[union-attr]
    assert path.stat().st_size == len(data) // 2
    again.commit("g", [("t", 0, 3, None)])
    again.close()
    third = open_store(tmp_path)
    assert third.get("g", "t", 0).offset == 3  # type: ignore[union-attr]
    third.close()


def test_corrupt_entry_and_garbage_are_cut(tmp_path: Path) -> None:
    store = open_store(tmp_path)
    store.commit("g", [("t", 0, 1, None)])
    store.close()
    path = tmp_path / "offsets.log"
    good = path.read_bytes()
    bad = bytearray(good)
    bad[-1] ^= 0xFF
    path.write_bytes(good + bytes(bad) + b"\xff" * 40)
    again = open_store(tmp_path)
    assert again.get("g", "t", 0).offset == 1  # type: ignore[union-attr]
    assert path.read_bytes() == good
    again.close()


def test_compaction_keeps_live_entries(tmp_path: Path) -> None:
    store = open_store(tmp_path, compact_min_entries=50)
    for i in range(200):
        store.commit("g", [("t", i % 3, i, None)])
    assert store.entries < 60
    size = (tmp_path / "offsets.log").stat().st_size
    store.close()
    assert size < 60 * 40
    again = open_store(tmp_path)
    assert {k: v.offset for k, v in again.group_offsets("g").items()} == {
        ("t", 0): 198,
        ("t", 1): 199,
        ("t", 2): 197,
    }
    again.close()


def test_leftover_temp_file_is_ignored(tmp_path: Path) -> None:
    (tmp_path / "offsets.tmp").write_bytes(b"partial")
    store = open_store(tmp_path)
    assert not (tmp_path / "offsets.tmp").exists()
    store.close()
