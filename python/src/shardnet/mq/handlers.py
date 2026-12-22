# SPDX-License-Identifier: Apache-2.0
"""Request handlers: what the broker does for each API.

Handlers receive a decoded request body and return a response body; the
connection layer (:mod:`.broker`) does the framing, error frames and
limits. Per-item problems (an unknown partition, a stale generation) are
reported as error codes inside the response so the rest of the request
still succeeds.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from shardnet.common.log import get_logger

from . import messages as m
from .config import FRAME_HEADROOM
from .errors import ErrorCode, MQError
from .schema import Struct

if TYPE_CHECKING:
    from .broker import Broker, ClientInfo

__all__ = ["Handlers"]

log = get_logger("mq.handlers")

Handler = Callable[[Any, "ClientInfo", int], Awaitable[Struct | None]]


class Handlers:
    """Maps API keys to coroutines implementing them."""

    def __init__(self, broker: Broker) -> None:
        self.broker = broker
        self.table: dict[m.ApiKey, Handler] = {
            m.ApiKey.API_VERSIONS: self.api_versions,
            m.ApiKey.METADATA: self.metadata,
            m.ApiKey.CREATE_TOPICS: self.create_topics,
            m.ApiKey.DELETE_TOPICS: self.delete_topics,
            m.ApiKey.LIST_TOPICS: self.list_topics,
            m.ApiKey.PRODUCE: self.produce,
            m.ApiKey.FETCH: self.fetch,
            m.ApiKey.LIST_OFFSETS: self.list_offsets,
            m.ApiKey.JOIN_GROUP: self.join_group,
            m.ApiKey.SYNC_GROUP: self.sync_group,
            m.ApiKey.HEARTBEAT: self.heartbeat,
            m.ApiKey.LEAVE_GROUP: self.leave_group,
            m.ApiKey.OFFSET_COMMIT: self.offset_commit,
            m.ApiKey.OFFSET_FETCH: self.offset_fetch,
            m.ApiKey.DESCRIBE_GROUPS: self.describe_groups,
            m.ApiKey.LIST_GROUPS: self.list_groups,
            m.ApiKey.DELETE_GROUPS: self.delete_groups,
        }

    async def api_versions(
        self, req: m.ApiVersionsRequest, client: ClientInfo, version: int
    ) -> m.ApiVersionsResponse:
        return m.ApiVersionsResponse(
            0,
            [
                m.ApiVersionRange(int(spec.key), spec.min_version, spec.max_version)
                for spec in m.APIS.values()
                if spec.key in self.table
            ],
        )

    async def metadata(
        self, req: m.MetadataRequest, client: ClientInfo, version: int
    ) -> m.MetadataResponse:
        topics = self.broker.topics
        names = [t.name for t in topics] if req.topics is None else req.topics
        out = []
        for name in names:
            topic = topics.get(name)
            if topic is None:
                out.append(
                    m.TopicMetadata(int(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION), name, 0)
                )
            else:
                out.append(m.TopicMetadata(0, name, len(topic.partitions)))
        host, port = self.broker.address
        return m.MetadataResponse(host, port, out)

    async def create_topics(
        self, req: m.CreateTopicsRequest, client: ClientInfo, version: int
    ) -> m.CreateTopicsResponse:
        results = []
        for item in req.topics:
            try:
                self.broker.topics.create(
                    item.name, item.partitions, {c.key: c.value for c in item.configs}
                )
            except MQError as e:
                results.append(m.TopicResult(item.name, int(e.code), e.message))
            except OSError as e:
                log.warning("creating topic %s failed: %s", item.name, e)
                results.append(
                    m.TopicResult(item.name, int(ErrorCode.STORAGE_ERROR), str(e))
                )
            else:
                results.append(m.TopicResult(item.name, 0))
        return m.CreateTopicsResponse(results)

    async def delete_topics(
        self, req: m.DeleteTopicsRequest, client: ClientInfo, version: int
    ) -> m.DeleteTopicsResponse:
        results = []
        for name in req.names:
            try:
                await self.broker.delete_topic(name)
            except MQError as e:
                results.append(m.TopicResult(name, int(e.code), e.message))
            else:
                results.append(m.TopicResult(name, 0))
        return m.DeleteTopicsResponse(results)

    async def list_topics(
        self, req: m.ListTopicsRequest, client: ClientInfo, version: int
    ) -> m.ListTopicsResponse:
        listings = []
        for topic in self.broker.topics:
            parts = [
                m.PartitionInfo(
                    p.index,
                    p.log.log_start_offset,
                    p.log.log_end_offset,
                    p.log.high_watermark,
                    p.log.size,
                    len(p.log.segments),
                )
                for p in topic.partitions
            ]
            configs = [
                m.ConfigEntry(k, v) for k, v in topic.config.to_strings().items()
            ]
            listings.append(m.TopicListing(topic.name, parts, configs))
        return m.ListTopicsResponse(listings)

    async def produce(
        self, req: m.ProduceRequest, client: ClientInfo, version: int
    ) -> m.ProduceResponse | None:
        """Append each partition's batches; acks=0 sends no response.

        ``timeout_ms`` bounds how long the response waits for an append
        (in practice, for fsync). The append itself is shielded and
        completes regardless, as a timed-out produce may still succeed.
        """
        if req.acks not in (m.ACKS_NONE, m.ACKS_LEADER, m.ACKS_ALL):
            raise MQError(ErrorCode.INVALID_REQUEST, f"invalid acks {req.acks}")
        wait = max(req.timeout_ms, 0) / 1000
        durable = req.acks == m.ACKS_ALL
        topics = []
        for item in req.topics:
            results = [
                await self._produce_one(
                    item.name, p.partition, p.records, durable, wait
                )
                for p in item.partitions
            ]
            topics.append(m.ProduceTopicResult(item.name, results))
        return None if req.acks == m.ACKS_NONE else m.ProduceResponse(topics)

    async def _produce_one(
        self, topic: str, index: int, records: bytes, durable: bool, wait: float
    ) -> m.ProducePartitionResult:
        try:
            part = self.broker.topics.partition(topic, index)
            task = asyncio.ensure_future(part.append(records, durable=durable))
            result = await asyncio.wait_for(asyncio.shield(task), wait)
        except MQError as e:
            return m.ProducePartitionResult(index, int(e.code))
        except TimeoutError:
            return m.ProducePartitionResult(index, int(ErrorCode.REQUEST_TIMED_OUT))
        except OSError as e:
            log.warning("append to %s/%d failed: %s", topic, index, e)
            return m.ProducePartitionResult(index, int(ErrorCode.STORAGE_ERROR))
        return m.ProducePartitionResult(
            index, 0, result.base_offset, part.log_start_offset
        )

    async def fetch(
        self, req: m.FetchRequest, client: ClientInfo, version: int
    ) -> m.FetchResponse:
        """Read from every requested partition, long-polling if asked to.

        If fewer than ``min_bytes`` are available the request waits, up to
        ``max_wait_ms`` (capped by the broker's ``max_fetch_wait``), for an
        append to any requested partition, then reads again. Errors and
        broker shutdown end the wait early.
        """
        loop = asyncio.get_running_loop()
        wait = min(max(req.max_wait_ms, 0) / 1000, self.broker.config.max_fetch_wait)
        deadline = loop.time() + wait
        while True:
            response, total, failed = self._read_fetch(req)
            remaining = deadline - loop.time()
            if total >= req.min_bytes or failed or remaining <= 0:
                return response
            if not await self._wait_for_data(req, remaining):
                return response

    async def _wait_for_data(self, req: m.FetchRequest, wait: float) -> bool:
        """Sleep until an append, the deadline or shutdown; False if done."""
        waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        watched = []
        for item in req.topics:
            for p in item.partitions:
                part = self.broker.topics.partition(item.name, p.partition)
                part.watch(waiter)
                watched.append(part)
        if not self.broker.watch_shutdown(waiter):
            return False
        try:
            await asyncio.wait_for(waiter, wait)
        except TimeoutError:
            return False
        finally:
            for part in watched:
                part.unwatch(waiter)
            self.broker.unwatch_shutdown(waiter)
        return True

    def _read_fetch(self, req: m.FetchRequest) -> tuple[m.FetchResponse, int, bool]:
        """One pass over the partitions: (response, bytes read, any error).

        The first batch is returned whole even if it exceeds the budget, so
        that a consumer always makes progress; later reads stop at the
        budget. Either way the data stays within the frame limit minus the
        headroom, because no topic accepts a batch larger than that, and
        the headroom covers the per-partition fields of the response.
        """
        cfg = self.broker.config
        slots = sum(len(t.partitions) for t in req.topics)
        budget = max(
            0,
            min(req.max_bytes, cfg.max_frame_bytes - FRAME_HEADROOM)
            - 64 * slots
            - sum(len(t.name) for t in req.topics),
        )
        total = 0
        failed = False
        topics = []
        for item in req.topics:
            results = []
            for p in item.partitions:
                hw = start = -1
                try:
                    part = self.broker.topics.partition(item.name, p.partition)
                    hw, start = part.high_watermark, part.log_start_offset
                    limit = max(0, min(p.max_bytes, budget - total))
                    data = part.read(p.fetch_offset, limit, min_one=total == 0)
                except MQError as e:
                    failed = True
                    results.append(
                        m.FetchPartitionResult(p.partition, int(e.code), hw, start)
                    )
                    continue
                total += len(data)
                results.append(m.FetchPartitionResult(p.partition, 0, hw, start, data))
            topics.append(m.FetchTopicResult(item.name, results))
        return m.FetchResponse(topics), total, failed

    async def list_offsets(
        self, req: m.ListOffsetsRequest, client: ClientInfo, version: int
    ) -> m.ListOffsetsResponse:
        topics = []
        for item in req.topics:
            results = []
            for p in item.partitions:
                try:
                    part = self.broker.topics.partition(item.name, p.partition)
                except MQError as e:
                    results.append(
                        m.ListOffsetsPartitionResult(p.partition, int(e.code))
                    )
                    continue
                if p.timestamp == m.EARLIEST_TIMESTAMP:
                    offset = part.log_start_offset
                elif p.timestamp == m.LATEST_TIMESTAMP:
                    offset = part.high_watermark
                else:
                    offset = part.log.offset_for_timestamp(p.timestamp)
                results.append(m.ListOffsetsPartitionResult(p.partition, 0, offset))
            topics.append(m.ListOffsetsTopicResult(item.name, results))
        return m.ListOffsetsResponse(topics)

    async def join_group(
        self, req: m.JoinGroupRequest, client: ClientInfo, version: int
    ) -> m.JoinGroupResponse:
        # Version 0 has no rebalance timeout; the session timeout stands in.
        rebalance = req.rebalance_timeout_ms if version >= 1 else req.session_timeout_ms
        if rebalance < 0:
            rebalance = req.session_timeout_ms
        result = await self.broker.groups.join(
            req.group_id,
            req.member_id,
            client_id=req.client_id,
            client_host=client.host,
            protocol_type=req.protocol_type,
            protocols=[(p.name, p.metadata) for p in req.protocols],
            session_timeout_ms=req.session_timeout_ms,
            rebalance_timeout_ms=rebalance,
        )
        return m.JoinGroupResponse(
            int(result.error),
            result.generation,
            result.protocol,
            result.leader_id,
            result.member_id,
            [m.JoinGroupMember(mid, meta) for mid, meta in result.members],
        )

    async def sync_group(
        self, req: m.SyncGroupRequest, client: ClientInfo, version: int
    ) -> m.SyncGroupResponse:
        result = await self.broker.groups.sync(
            req.group_id,
            req.generation,
            req.member_id,
            {a.member_id: a.assignment for a in req.assignments},
        )
        return m.SyncGroupResponse(int(result.error), result.assignment)

    async def heartbeat(
        self, req: m.HeartbeatRequest, client: ClientInfo, version: int
    ) -> m.HeartbeatResponse:
        code = self.broker.groups.heartbeat(req.group_id, req.generation, req.member_id)
        return m.HeartbeatResponse(int(code))

    async def leave_group(
        self, req: m.LeaveGroupRequest, client: ClientInfo, version: int
    ) -> m.LeaveGroupResponse:
        return m.LeaveGroupResponse(
            int(self.broker.groups.leave(req.group_id, req.member_id))
        )

    async def offset_commit(
        self, req: m.OffsetCommitRequest, client: ClientInfo, version: int
    ) -> m.OffsetCommitResponse:
        offsets = [
            (topic.name, p.partition, p.offset, p.metadata)
            for topic in req.topics
            for p in topic.partitions
        ]
        results = await self.broker.groups.commit_offsets(
            req.group_id, req.generation, req.member_id, offsets
        )
        return m.OffsetCommitResponse(
            [
                m.OffsetCommitTopicResult(
                    topic.name,
                    [
                        m.PartitionError(
                            p.partition, int(results[topic.name, p.partition])
                        )
                        for p in topic.partitions
                    ],
                )
                for topic in req.topics
            ]
        )

    async def offset_fetch(
        self, req: m.OffsetFetchRequest, client: ClientInfo, version: int
    ) -> m.OffsetFetchResponse:
        if not req.group_id:
            return m.OffsetFetchResponse(int(ErrorCode.INVALID_GROUP_ID))
        wanted = (
            None
            if req.topics is None
            else [(t.name, p) for t in req.topics for p in t.partitions]
        )
        found = self.broker.groups.fetch_offsets(req.group_id, wanted)
        by_topic: dict[str, list[m.OffsetFetchPartition]] = {}
        for (topic, partition), committed in sorted(found.items()):
            entry = (
                m.OffsetFetchPartition(partition, -1)
                if committed is None
                else m.OffsetFetchPartition(
                    partition, committed.offset, committed.metadata
                )
            )
            by_topic.setdefault(topic, []).append(entry)
        return m.OffsetFetchResponse(
            0, [m.OffsetFetchTopicResult(t, parts) for t, parts in by_topic.items()]
        )

    async def describe_groups(
        self, req: m.DescribeGroupsRequest, client: ClientInfo, version: int
    ) -> m.DescribeGroupsResponse:
        out = []
        for group_id in req.groups:
            group = self.broker.groups.describe(group_id)
            if group is None:
                out.append(
                    m.GroupDescription(int(ErrorCode.GROUP_ID_NOT_FOUND), group_id)
                )
                continue
            members = [
                m.GroupMemberDescription(
                    member.member_id,
                    member.client_id,
                    member.client_host,
                    member.metadata(group.protocol),
                    member.assignment,
                )
                for member in group.members.values()
            ]
            out.append(
                m.GroupDescription(
                    0,
                    group_id,
                    group.state.value,
                    group.generation,
                    group.protocol_type or "",
                    group.protocol or "",
                    group.leader_id or "",
                    members,
                )
            )
        return m.DescribeGroupsResponse(out)

    async def list_groups(
        self, req: m.ListGroupsRequest, client: ClientInfo, version: int
    ) -> m.ListGroupsResponse:
        groups = self.broker.groups
        names = sorted(set(groups.groups) | groups.store.groups())
        listings = []
        for name in names:
            group = groups.describe(name)
            state = group.state.value if group else "Empty"
            ptype = (group.protocol_type if group else None) or ""
            listings.append(m.GroupListing(name, state, ptype))
        return m.ListGroupsResponse(0, listings)

    async def delete_groups(
        self, req: m.DeleteGroupsRequest, client: ClientInfo, version: int
    ) -> m.DeleteGroupsResponse:
        results = [
            m.GroupResult(
                group_id, int(await self.broker.groups.delete_group(group_id))
            )
            for group_id in req.groups
        ]
        return m.DeleteGroupsResponse(results)
