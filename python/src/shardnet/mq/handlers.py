# SPDX-License-Identifier: Apache-2.0
"""Request handlers: what the broker does for each API.

Handlers receive a decoded request body and return a response body; the
connection layer (:mod:`.broker`) does the framing, error frames and
limits. Per-item problems (an unknown partition, a stale generation) are
reported as error codes inside the response so the rest of the request
still succeeds.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from shardnet.common.log import get_logger

from . import messages as m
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
