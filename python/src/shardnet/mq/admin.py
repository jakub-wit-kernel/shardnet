# SPDX-License-Identifier: Apache-2.0
"""Admin client: topics, groups and offsets, for tools and tests.

Every method maps onto one request. Per-item errors in the response are
raised as :class:`MQError` so callers can use ordinary exception
handling; batch methods that operate on many items return the per-item
codes instead.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from . import messages as m
from .client import Client
from .errors import ErrorCode, MQError, raise_for_code

__all__ = ["Admin", "GroupInfo", "MemberInfo", "PartitionStats", "TopicInfo"]


@dataclass(frozen=True)
class PartitionStats:
    partition: int
    log_start_offset: int
    log_end_offset: int
    high_watermark: int
    size_bytes: int
    segments: int


@dataclass(frozen=True)
class TopicInfo:
    name: str
    partitions: tuple[PartitionStats, ...]
    config: dict[str, str]


@dataclass(frozen=True)
class MemberInfo:
    member_id: str
    client_id: str
    client_host: str
    assignment: bytes


@dataclass(frozen=True)
class GroupInfo:
    group_id: str
    state: str
    generation: int
    protocol: str
    leader_id: str
    members: tuple[MemberInfo, ...]


class Admin:
    """Administrative operations against one broker."""

    def __init__(
        self,
        bootstrap: str,
        *,
        connect_timeout: float = 10.0,
        request_timeout: float = 30.0,
    ) -> None:
        self.client = Client(
            bootstrap, connect_timeout=connect_timeout, request_timeout=request_timeout
        )

    async def __aenter__(self) -> Admin:
        await self.client.connection()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self.client.close()

    async def create_topic(
        self, name: str, partitions: int = 1, config: Mapping[str, str] | None = None
    ) -> None:
        """Create one topic; raises ``TOPIC_ALREADY_EXISTS`` and friends."""
        (code,) = (
            await self.create_topics([(name, partitions, config or {})])
        ).values()
        raise_for_code(code, name)

    async def create_topics(
        self, topics: Sequence[tuple[str, int, Mapping[str, str]]]
    ) -> dict[str, ErrorCode]:
        req = m.CreateTopicsRequest(
            [
                m.CreatableTopic(
                    name, partitions, [m.ConfigEntry(k, v) for k, v in cfg.items()]
                )
                for name, partitions, cfg in topics
            ]
        )
        resp = await self.client.call(
            m.ApiKey.CREATE_TOPICS, req, m.CreateTopicsResponse
        )
        return {t.name: ErrorCode.parse(t.error) for t in resp.topics}

    async def delete_topic(self, name: str) -> None:
        resp = await self.client.call(
            m.ApiKey.DELETE_TOPICS,
            m.DeleteTopicsRequest([name]),
            m.DeleteTopicsResponse,
        )
        (result,) = resp.topics
        raise_for_code(result.error, result.message or name)

    async def list_topics(self) -> list[TopicInfo]:
        resp = await self.client.call(
            m.ApiKey.LIST_TOPICS, m.ListTopicsRequest(), m.ListTopicsResponse
        )
        return [
            TopicInfo(
                t.name,
                tuple(
                    PartitionStats(
                        p.partition,
                        p.log_start_offset,
                        p.log_end_offset,
                        p.high_watermark,
                        p.size_bytes,
                        p.segments,
                    )
                    for p in t.partitions
                ),
                {c.key: c.value for c in t.configs},
            )
            for t in resp.topics
        ]

    async def partition_count(self, topic: str) -> int:
        """Number of partitions of ``topic`` (``UNKNOWN_TOPIC_OR_PARTITION``)."""
        resp = await self.client.call(
            m.ApiKey.METADATA, m.MetadataRequest([topic]), m.MetadataResponse
        )
        (meta,) = resp.topics
        raise_for_code(meta.error, topic)
        return meta.partitions

    async def list_offsets(
        self, topic: str, timestamp: int = m.LATEST_TIMESTAMP
    ) -> dict[int, int]:
        """Offset per partition for a timestamp (or earliest / latest)."""
        count = await self.partition_count(topic)
        req = m.ListOffsetsRequest(
            [
                m.ListOffsetsTopic(
                    topic, [m.ListOffsetsPartition(p, timestamp) for p in range(count)]
                )
            ]
        )
        resp = await self.client.call(m.ApiKey.LIST_OFFSETS, req, m.ListOffsetsResponse)
        out = {}
        for p in resp.topics[0].partitions:
            raise_for_code(p.error, f"{topic}/{p.partition}")
            out[p.partition] = p.offset
        return out

    async def list_groups(self) -> list[tuple[str, str]]:
        """``(group_id, state)`` of every group the broker knows."""
        resp = await self.client.call(
            m.ApiKey.LIST_GROUPS, m.ListGroupsRequest(), m.ListGroupsResponse
        )
        raise_for_code(resp.error)
        return [(g.group_id, g.state) for g in resp.groups]

    async def describe_group(self, group_id: str) -> GroupInfo:
        resp = await self.client.call(
            m.ApiKey.DESCRIBE_GROUPS,
            m.DescribeGroupsRequest([group_id]),
            m.DescribeGroupsResponse,
        )
        (g,) = resp.groups
        raise_for_code(g.error, group_id)
        return GroupInfo(
            g.group_id,
            g.state,
            g.generation,
            g.protocol,
            g.leader_id,
            tuple(
                MemberInfo(x.member_id, x.client_id, x.client_host, x.assignment)
                for x in g.members
            ),
        )

    async def delete_group(self, group_id: str) -> None:
        """Delete an inactive group and its offsets (``GROUP_NOT_EMPTY``)."""
        resp = await self.client.call(
            m.ApiKey.DELETE_GROUPS,
            m.DeleteGroupsRequest([group_id]),
            m.DeleteGroupsResponse,
        )
        (result,) = resp.groups
        raise_for_code(result.error, group_id)

    async def committed_offsets(self, group_id: str) -> dict[tuple[str, int], int]:
        """Every committed offset of a group."""
        resp = await self.client.call(
            m.ApiKey.OFFSET_FETCH,
            m.OffsetFetchRequest(group_id, None),
            m.OffsetFetchResponse,
        )
        if resp.error:
            raise MQError(ErrorCode.parse(resp.error), group_id)
        return {
            (t.name, p.partition): p.offset for t in resp.topics for p in t.partitions
        }
