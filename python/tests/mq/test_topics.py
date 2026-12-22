# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from shardnet.mq.config import TopicConfig
from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.records import build_batch, decode_batch, iter_batches
from shardnet.mq.topics import TopicManager, split_batches, validate_topic_name

DEFAULTS = TopicConfig(segment_bytes=4096, max_batch_bytes=1024)


def batch(*values: bytes) -> bytes:
    return build_batch([(None, v, [], 1) for v in values])


def values(data: bytes) -> list[bytes | None]:
    return [r.value for _, v in iter_batches(data) for r in decode_batch(v)]


@pytest.mark.parametrize("name", ["orders", "a.b-c_d", "X" * 200])
def test_valid_names(name: str) -> None:
    validate_topic_name(name)


@pytest.mark.parametrize("name", ["", ".", "..", "a/b", "x" * 201, "__offsets", "é"])
def test_invalid_names(name: str) -> None:
    with pytest.raises(MQError) as info:
        validate_topic_name(name)
    assert info.value.code is ErrorCode.INVALID_TOPIC


def test_split_batches() -> None:
    a, b = batch(b"1"), batch(b"2", b"3")
    assert list(split_batches(a + b)) == [a, b]
    with pytest.raises(MQError, match="truncated"):
        list(split_batches(a + b[:-1]))


async def test_create_list_and_reload(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    mgr.create("orders", 3, {"fsync": "always"})
    mgr.create("audit", 1)
    assert [t.name for t in mgr] == ["audit", "orders"]
    meta = json.loads((tmp_path / "topics/orders/topic.json").read_text())
    assert meta["config"] == {"fsync": "always"}
    await mgr.partition("orders", 2).append(batch(b"x"))
    await mgr.close()

    again = TopicManager(tmp_path, DEFAULTS)
    again.load()
    assert len(again) == 2
    orders = again.get("orders")
    assert orders is not None
    assert orders.config.fsync.value == "always"
    assert again.partition("orders", 2).high_watermark == 1
    await again.close()


async def test_create_errors(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS, max_partitions=8)
    mgr.load()
    mgr.create("t", 1)
    cases = [
        (("t", 1, None), ErrorCode.TOPIC_ALREADY_EXISTS),
        (("u", 0, None), ErrorCode.INVALID_PARTITIONS),
        (("u", 9, None), ErrorCode.INVALID_PARTITIONS),
        (("u", 1, {"fsync": "maybe"}), ErrorCode.INVALID_CONFIG),
        (("u", 1, {"nope": "1"}), ErrorCode.INVALID_CONFIG),
        (("../u", 1, None), ErrorCode.INVALID_TOPIC),
    ]
    for args, code in cases:
        with pytest.raises(MQError) as info:
            mgr.create(*args)  # type: ignore[arg-type]
        assert info.value.code is code
    assert "u" not in mgr
    await mgr.close()


async def test_unknown_partition(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    mgr.create("t", 2)
    for topic, index in [("t", 2), ("t", -1), ("nope", 0)]:
        with pytest.raises(MQError) as info:
            mgr.partition(topic, index)
        assert info.value.code is ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
    await mgr.close()


async def test_append_is_all_or_nothing(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    part = mgr.create("t", 1).partitions[0]
    result = await part.append(batch(b"a") + batch(b"b", b"c"))
    assert (result.base_offset, result.last_offset) == (0, 2)
    damaged = bytearray(batch(b"d"))
    damaged[-1] ^= 1
    with pytest.raises(MQError) as info:
        await part.append(batch(b"ok") + bytes(damaged))
    assert info.value.code is ErrorCode.CORRUPT_MESSAGE
    with pytest.raises(MQError) as info:
        await part.append(batch(b"ok") + batch(b"x" * 2000))
    assert info.value.code is ErrorCode.MESSAGE_TOO_LARGE
    with pytest.raises(MQError):
        await part.append(b"")
    assert part.high_watermark == 3
    assert values(part.read(0, 1 << 20)) == [b"a", b"b", b"c"]
    await mgr.close()


async def test_durable_append_flushes(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    part = mgr.create("t", 1).partitions[0]
    await part.append(batch(b"a"))
    assert part.log.dirty
    await part.append(batch(b"b"), durable=True)
    assert not part.log.dirty
    await mgr.close()


async def test_always_policy_exposes_data_after_fsync(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    part = mgr.create("t", 1, {"fsync": "always"}).partitions[0]
    await part.append(batch(b"a"))
    assert part.high_watermark == 1
    assert not part.log.dirty
    await mgr.close()


async def test_watchers_wake_on_append_and_close(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    part = mgr.create("t", 1).partitions[0]
    loop = asyncio.get_running_loop()
    waiter: asyncio.Future[None] = loop.create_future()
    part.watch(waiter)
    assert not waiter.done()
    await part.append(batch(b"a"))
    assert waiter.done()

    other: asyncio.Future[None] = loop.create_future()
    part.watch(other)
    part.unwatch(other)
    await part.append(batch(b"b"))
    assert not other.done()

    closing: asyncio.Future[None] = loop.create_future()
    part.watch(closing)
    await mgr.delete("t")
    assert closing.done()
    late: asyncio.Future[None] = loop.create_future()
    part.watch(late)
    assert late.done()
    with pytest.raises(MQError) as info:
        await part.append(batch(b"c"))
    assert info.value.code is ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
    with pytest.raises(MQError):
        part.read(0, 100)


async def test_delete_removes_data(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    mgr.create("t", 2)
    await mgr.delete("t")
    assert not (tmp_path / "topics/t").exists()
    assert list((tmp_path / "topics").iterdir()) == []
    with pytest.raises(MQError):
        await mgr.delete("t")
    mgr.create("t", 1)
    assert mgr.partition("t", 0).high_watermark == 0
    await mgr.close()


async def test_load_cleans_up_and_skips_broken_topics(tmp_path: Path) -> None:
    root = tmp_path / "topics"
    (root / ".deleting-old-1" / "0").mkdir(parents=True)
    (root / "broken").mkdir()
    (root / "broken" / "topic.json").write_text("{not json")
    (root / "stray").mkdir()
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    assert len(mgr) == 0
    assert not (root / ".deleting-old-1").exists()
    await mgr.close()


async def test_maintain_applies_retention(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS)
    mgr.load()
    part = mgr.create("t", 1, {"retention_bytes": "4KiB"}).partitions[0]
    for i in range(80):
        await part.append(batch(str(i).encode() * 100))
    segments = len(part.log.segments)
    await mgr.maintain()
    assert len(part.log.segments) < segments
    assert part.log_start_offset > 0
    await mgr.close()


async def test_max_batch_limit(tmp_path: Path) -> None:
    mgr = TopicManager(tmp_path, DEFAULTS, max_batch_limit=2048)
    mgr.load()
    mgr.create("ok", 1, {"max_batch_bytes": "2KiB"})
    with pytest.raises(MQError) as info:
        mgr.create("big", 1, {"max_batch_bytes": "3KiB"})
    assert info.value.code is ErrorCode.INVALID_CONFIG
    assert "frame limit" in info.value.message
    assert "big" not in mgr
    await mgr.close()
