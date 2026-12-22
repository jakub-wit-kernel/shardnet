# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.mq import messages as m
from shardnet.mq.admin import Admin
from shardnet.mq.broker import Broker
from shardnet.mq.errors import ErrorCode, MQError
from shardnet.mq.records import build_batch


async def test_topic_lifecycle(broker: Broker) -> None:
    async with Admin(f"127.0.0.1:{broker.port}") as admin:
        await admin.create_topic("orders", 3, {"retention_bytes": "1MiB"})
        with pytest.raises(MQError) as info:
            await admin.create_topic("orders", 1)
        assert info.value.code is ErrorCode.TOPIC_ALREADY_EXISTS
        codes = await admin.create_topics([("a", 1, {}), ("b", 0, {})])
        assert codes == {"a": ErrorCode.NONE, "b": ErrorCode.INVALID_PARTITIONS}
        topics = {t.name: t for t in await admin.list_topics()}
        assert set(topics) == {"a", "orders"}
        assert len(topics["orders"].partitions) == 3
        assert topics["orders"].config["retention_bytes"] == str(1024 * 1024)
        assert await admin.partition_count("orders") == 3
        await admin.delete_topic("orders")
        with pytest.raises(MQError) as info:
            await admin.delete_topic("orders")
        assert info.value.code is ErrorCode.UNKNOWN_TOPIC_OR_PARTITION
        with pytest.raises(MQError):
            await admin.partition_count("orders")


async def test_list_offsets(broker: Broker) -> None:
    broker.topics.create("t", 2)
    part = broker.topics.partition("t", 1)
    await part.append(build_batch([(None, b"x", [], 100), (None, b"y", [], 200)]))
    async with Admin(f"127.0.0.1:{broker.port}") as admin:
        assert await admin.list_offsets("t") == {0: 0, 1: 2}
        assert await admin.list_offsets("t", m.EARLIEST_TIMESTAMP) == {0: 0, 1: 0}
        assert await admin.list_offsets("t", 150) == {0: 0, 1: 1}
        stats = (await admin.list_topics())[0].partitions[1]
        assert (stats.log_end_offset, stats.high_watermark, stats.segments) == (2, 2, 1)
        assert stats.size_bytes > 0


async def test_groups(broker: Broker) -> None:
    broker.topics.create("t", 1)
    await broker.groups.commit_offsets("g", -1, "", [("t", 0, 12, None)])
    async with Admin(f"127.0.0.1:{broker.port}") as admin:
        assert await admin.list_groups() == [("g", "Empty")]
        info = await admin.describe_group("g")
        assert (info.state, info.members) == ("Empty", ())
        assert await admin.committed_offsets("g") == {("t", 0): 12}
        with pytest.raises(MQError) as err:
            await admin.describe_group("missing")
        assert err.value.code is ErrorCode.GROUP_ID_NOT_FOUND
        with pytest.raises(MQError):
            await admin.committed_offsets("")


async def test_delete_group(broker: Broker) -> None:
    broker.topics.create("t", 1)
    await broker.groups.commit_offsets("old", -1, "", [("t", 0, 3, None)])
    async with Admin(f"127.0.0.1:{broker.port}") as admin:
        await admin.delete_group("old")
        assert await admin.list_groups() == []
        with pytest.raises(MQError) as info:
            await admin.delete_group("old")
        assert info.value.code is ErrorCode.GROUP_ID_NOT_FOUND
