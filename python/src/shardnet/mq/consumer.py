# SPDX-License-Identifier: Apache-2.0
"""Consumer: fetching, positions, seeking and offset commits.

A consumer reads a set of partitions. Its *position* in each is the
offset of the next record :meth:`Consumer.poll` will return. Fetches
long-poll the broker for every assigned partition whose local buffer is
empty, starting at its position; records below the position (the head
of a batch that straddles it) are dropped, and the rest are buffered per
partition and handed out up to ``max_records`` per poll, so a position
only moves past records the application has actually received.

A partition without a position gets one from the group's committed
offset, or else from ``auto_offset_reset`` (``earliest``, ``latest`` or
``none`` to raise). The same policy applies when a fetch reports
``OFFSET_OUT_OF_RANGE``, for instance after retention removed the
segment the consumer was reading; the fetch response says where the
log now starts and ends.

Commits store positions under ``group_id``. Without group membership
(manual :meth:`Consumer.assign`) they are standalone commits, which the
broker accepts only while no members are active in the group.
"""

from __future__ import annotations

import asyncio
import collections
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Literal

from shardnet.common.log import get_logger

from . import messages as m
from .client import Client
from .errors import ErrorCode, MQError
from .records import Header, decode_batch, iter_batches

__all__ = ["Consumer", "ConsumerRecord", "TopicPartition"]

log = get_logger("mq.consumer")

TopicPartition = tuple[str, int]
OffsetReset = Literal["earliest", "latest", "none"]


@dataclass(frozen=True, slots=True)
class ConsumerRecord:
    topic: str
    partition: int
    offset: int
    timestamp: int
    key: bytes | None
    value: bytes | None
    headers: tuple[Header, ...] = ()


class Consumer:
    """Reads records from assigned partitions of one broker."""

    def __init__(
        self,
        bootstrap: str,
        *,
        group_id: str | None = None,
        client_id: str = "shardnet-consumer",
        auto_offset_reset: OffsetReset = "latest",
        fetch_max_wait_ms: int = 500,
        fetch_min_bytes: int = 1,
        fetch_max_bytes: int = 1024 * 1024,
        max_partition_fetch_bytes: int = 1024 * 1024,
        request_timeout: float = 30.0,
    ) -> None:
        if auto_offset_reset not in ("earliest", "latest", "none"):
            raise ValueError("auto_offset_reset must be earliest, latest or none")
        self.client = Client(bootstrap, request_timeout=request_timeout)
        self.group_id = group_id
        self.client_id = client_id
        self.auto_offset_reset = auto_offset_reset
        self.fetch_max_wait = fetch_max_wait_ms / 1000
        self.fetch_min_bytes = fetch_min_bytes
        self.fetch_max_bytes = fetch_max_bytes
        self.max_partition_fetch_bytes = max_partition_fetch_bytes
        self.request_timeout = request_timeout
        self._assigned: set[TopicPartition] = set()
        self._positions: dict[TopicPartition, int] = {}
        self._buffers: dict[TopicPartition, collections.deque[ConsumerRecord]] = {}
        self._closed = False

    async def __aenter__(self) -> Consumer:
        await self.client.connection()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    # -- assignment and positions --------------------------------------------

    def assign(self, partitions: Iterable[TopicPartition]) -> None:
        """Read exactly these partitions (no group membership)."""
        self._set_assignment(set(partitions))

    def _set_assignment(self, partitions: set[TopicPartition]) -> None:
        self._assigned = partitions
        self._positions = {
            tp: p for tp, p in self._positions.items() if tp in partitions
        }
        self._buffers = {tp: b for tp, b in self._buffers.items() if tp in partitions}

    def assignment(self) -> set[TopicPartition]:
        return set(self._assigned)

    def position(self, tp: TopicPartition) -> int | None:
        """Offset of the next record poll() returns for ``tp``, if known."""
        return self._positions.get(tp)

    def seek(self, tp: TopicPartition, offset: int) -> None:
        """Continue ``tp`` from ``offset`` on the next poll."""
        if tp not in self._assigned:
            raise MQError(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, f"{tp} is not assigned")
        if offset < 0:
            raise ValueError("offset must be >= 0")
        self._positions[tp] = offset
        self._buffers.pop(tp, None)

    async def seek_to_beginning(
        self, partitions: Iterable[TopicPartition] | None = None
    ) -> None:
        await self._seek_to(m.EARLIEST_TIMESTAMP, partitions)

    async def seek_to_end(
        self, partitions: Iterable[TopicPartition] | None = None
    ) -> None:
        await self._seek_to(m.LATEST_TIMESTAMP, partitions)

    async def seek_to_timestamp(
        self, timestamp: int, partitions: Iterable[TopicPartition] | None = None
    ) -> None:
        """Continue from the first record at least as new as ``timestamp`` (ms)."""
        await self._seek_to(timestamp, partitions)

    async def _seek_to(
        self, timestamp: int, partitions: Iterable[TopicPartition] | None
    ) -> None:
        targets = set(self._assigned if partitions is None else partitions)
        for tp, offset in (await self._list_offsets(targets, timestamp)).items():
            self.seek(tp, offset)

    async def _list_offsets(
        self, partitions: Iterable[TopicPartition], timestamp: int
    ) -> dict[TopicPartition, int]:
        by_topic: dict[str, list[int]] = collections.defaultdict(list)
        for topic, partition in partitions:
            by_topic[topic].append(partition)
        if not by_topic:
            return {}
        req = m.ListOffsetsRequest(
            [
                m.ListOffsetsTopic(
                    t, [m.ListOffsetsPartition(p, timestamp) for p in ps]
                )
                for t, ps in by_topic.items()
            ]
        )
        resp = await self.client.call(m.ApiKey.LIST_OFFSETS, req, m.ListOffsetsResponse)
        out = {}
        for result in resp.topics:
            for p in result.partitions:
                if p.error:
                    raise MQError(
                        ErrorCode.parse(p.error), f"{result.name}/{p.partition}"
                    )
                out[result.name, p.partition] = p.offset
        return out

    async def _ensure_positions(self) -> None:
        """Give every assigned partition a position: committed, else reset."""
        missing = [tp for tp in self._assigned if tp not in self._positions]
        if not missing:
            return
        if self.group_id:
            for tp, offset in (await self._fetch_committed(missing)).items():
                if offset is not None and tp in self._assigned:
                    self._positions[tp] = offset
            missing = [tp for tp in missing if tp not in self._positions]
        if not missing:
            return
        if self.auto_offset_reset == "none":
            raise MQError(
                ErrorCode.OFFSET_OUT_OF_RANGE, f"no committed offset for {missing}"
            )
        stamp = (
            m.EARLIEST_TIMESTAMP
            if self.auto_offset_reset == "earliest"
            else m.LATEST_TIMESTAMP
        )
        for tp, offset in (await self._list_offsets(missing, stamp)).items():
            if tp in self._assigned:
                self._positions[tp] = offset

    # -- fetching --------------------------------------------------------------

    async def poll(
        self, timeout_ms: int = 1000, max_records: int = 500
    ) -> list[ConsumerRecord]:
        """Records from the assigned partitions, waiting up to ``timeout_ms``."""
        if self._closed:
            raise MQError(ErrorCode.NETWORK_ERROR, "consumer is closed")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(timeout_ms, 0) / 1000
        while True:
            await self._before_fetch()
            if any(self._buffers.values()):
                return self._drain(max_records)
            remaining = deadline - loop.time()
            if remaining <= 0:
                return []
            if not self._assigned:
                await self._idle(remaining)
                continue
            await self._ensure_positions()
            await self._fetch(min(remaining, self.fetch_max_wait))

    async def _before_fetch(self) -> None:
        """Hook for group membership; a plain consumer has nothing to do."""

    async def _idle(self, wait: float) -> None:
        await asyncio.sleep(min(wait, self.fetch_max_wait))

    async def _fetch(self, wait: float) -> None:
        requested = {
            tp: self._positions[tp]
            for tp in sorted(self._assigned)
            if tp in self._positions and not self._buffers.get(tp)
        }
        if not requested:
            return
        by_topic: dict[str, list[m.FetchPartition]] = collections.defaultdict(list)
        for (topic, partition), offset in requested.items():
            by_topic[topic].append(
                m.FetchPartition(partition, offset, self.max_partition_fetch_bytes)
            )
        req = m.FetchRequest(
            int(wait * 1000),
            self.fetch_min_bytes,
            self.fetch_max_bytes,
            [m.FetchTopic(t, ps) for t, ps in by_topic.items()],
        )
        resp = await self._send_fetch(req, wait)
        if resp is not None:
            self._absorb(resp, requested)

    async def _send_fetch(
        self, req: m.FetchRequest, wait: float
    ) -> m.FetchResponse | None:
        return await self.client.call(
            m.ApiKey.FETCH, req, m.FetchResponse, time_limit=wait + self.request_timeout
        )

    def _absorb(
        self, resp: m.FetchResponse, requested: Mapping[TopicPartition, int]
    ) -> None:
        for topic in resp.topics:
            for p in topic.partitions:
                tp = (topic.name, p.partition)
                position = self._positions.get(tp)
                if position is None or position != requested.get(tp):
                    continue  # reassigned or seeked while the fetch was out
                if p.error == ErrorCode.OFFSET_OUT_OF_RANGE:
                    self._reset_out_of_range(tp, p)
                    continue
                if p.error:
                    log.info("fetch %s/%d: %s", *tp, ErrorCode.parse(p.error).name)
                    continue
                buffered = self._buffers.setdefault(tp, collections.deque())
                for _, view in iter_batches(p.records):
                    for rec in decode_batch(view):
                        if rec.offset >= position:
                            buffered.append(
                                ConsumerRecord(
                                    tp[0],
                                    tp[1],
                                    rec.offset,
                                    rec.timestamp,
                                    rec.key,
                                    rec.value,
                                    rec.headers,
                                )
                            )

    def _reset_out_of_range(
        self, tp: TopicPartition, p: m.FetchPartitionResult
    ) -> None:
        if self.auto_offset_reset == "none":
            raise MQError(
                ErrorCode.OFFSET_OUT_OF_RANGE,
                f"{tp[0]}/{tp[1]} offset {self._positions[tp]} is out of range",
            )
        target = (
            p.log_start_offset
            if self.auto_offset_reset == "earliest"
            else p.high_watermark
        )
        if target < 0:
            # A v0 broker does not report the log start; ask for it.
            self._positions.pop(tp, None)
            return
        log.warning(
            "%s/%d: offset %d out of range, resetting to %d",
            *tp,
            self._positions[tp],
            target,
        )
        self._positions[tp] = target

    def _drain(self, max_records: int) -> list[ConsumerRecord]:
        out: list[ConsumerRecord] = []
        # Take from partitions in turn so a busy one cannot starve the rest.
        while len(out) < max_records:
            progressed = False
            for tp, buffered in self._buffers.items():
                if buffered and len(out) < max_records:
                    record = buffered.popleft()
                    out.append(record)
                    self._positions[tp] = record.offset + 1
                    progressed = True
            if not progressed:
                break
        return out

    # -- commits ---------------------------------------------------------------

    async def commit(self, offsets: Mapping[TopicPartition, int] | None = None) -> None:
        """Commit ``offsets`` (default: current positions) for the group."""
        if not self.group_id:
            raise MQError(ErrorCode.INVALID_GROUP_ID, "commit needs a group_id")
        if offsets is None:
            offsets = {
                tp: self._positions[tp]
                for tp in self._assigned
                if tp in self._positions
            }
        if not offsets:
            return
        generation, member_id = self._commit_identity()
        by_topic: dict[str, list[m.OffsetCommitPartition]] = collections.defaultdict(
            list
        )
        for (topic, partition), offset in offsets.items():
            by_topic[topic].append(m.OffsetCommitPartition(partition, offset))
        req = m.OffsetCommitRequest(
            self.group_id,
            generation,
            member_id,
            [m.OffsetCommitTopic(t, ps) for t, ps in by_topic.items()],
        )
        resp = await self.client.call(
            m.ApiKey.OFFSET_COMMIT, req, m.OffsetCommitResponse
        )
        for result in resp.topics:
            for p in result.partitions:
                if p.error:
                    code = ErrorCode.parse(p.error)
                    self._commit_failed(code)
                    raise MQError(code, f"commit of {result.name}/{p.partition} failed")

    def _commit_identity(self) -> tuple[int, str]:
        """Generation and member id to commit with (standalone: -1, "")."""
        return -1, ""

    def _commit_failed(self, code: ErrorCode) -> None:
        """Hook for group membership to react to fencing."""

    async def committed(self, tp: TopicPartition) -> int | None:
        """The group's committed offset for ``tp``."""
        return (await self._fetch_committed([tp])).get(tp)

    async def _fetch_committed(
        self, partitions: Iterable[TopicPartition]
    ) -> dict[TopicPartition, int | None]:
        if not self.group_id:
            raise MQError(
                ErrorCode.INVALID_GROUP_ID, "committed offsets need a group_id"
            )
        by_topic: dict[str, list[int]] = collections.defaultdict(list)
        for topic, partition in partitions:
            by_topic[topic].append(partition)
        req = m.OffsetFetchRequest(
            self.group_id, [m.OffsetFetchTopic(t, ps) for t, ps in by_topic.items()]
        )
        resp = await self.client.call(m.ApiKey.OFFSET_FETCH, req, m.OffsetFetchResponse)
        if resp.error:
            raise MQError(ErrorCode.parse(resp.error), self.group_id)
        return {
            (t.name, p.partition): (p.offset if p.offset >= 0 else None)
            for t in resp.topics
            for p in t.partitions
        }

    async def close(self) -> None:
        self._closed = True
        await self.client.close()
