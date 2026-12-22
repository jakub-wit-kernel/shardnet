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

Group membership (:meth:`Consumer.subscribe`) follows the eager
rebalance protocol: when the coordinator signals a rebalance (through a
heartbeat answer or a fenced commit), the next poll commits the current
positions (with auto-commit), calls ``on_revoke``, gives up every
partition, rejoins, and if elected leader computes the assignment with
the selected assignor before SyncGroup delivers each member's share,
followed by ``on_assign``. A background task heartbeats every
``heartbeat_interval_ms``; a pending long-poll is cut short as soon as a
rebalance is signalled, so the group is not held up by a fetch.

:meth:`Consumer.pause` stops fetching from partitions without giving
them up: records already buffered for them stay buffered, and poll
returns them only after :meth:`Consumer.resume`. Heartbeats continue, so
a paused consumer keeps its membership. A rebalance clears the pauses of
the partitions it takes away.
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import inspect
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from shardnet.common.log import get_logger

from . import messages as m
from .assignors import (
    ASSIGNORS,
    PROTOCOL_TYPE,
    decode_assignment,
    decode_subscription,
    encode_assignment,
    encode_subscription,
)
from .client import Client
from .errors import ErrorCode, MQError
from .records import Header, decode_batch, iter_batches

__all__ = ["Consumer", "ConsumerRecord", "RebalanceCallback", "TopicPartition"]

log = get_logger("mq.consumer")

TopicPartition = tuple[str, int]
OffsetReset = Literal["earliest", "latest", "none"]
RebalanceCallback = Callable[[set[TopicPartition]], Awaitable[None] | None]

# Errors after which a member must rejoin (and, for the last, re-register).
_REJOIN = frozenset(
    {
        ErrorCode.REBALANCE_IN_PROGRESS,
        ErrorCode.ILLEGAL_GENERATION,
        ErrorCode.UNKNOWN_MEMBER_ID,
    }
)
_REJOIN_BACKOFF = 0.05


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
        enable_auto_commit: bool = True,
        auto_commit_interval_ms: int = 5000,
        session_timeout_ms: int = 10_000,
        rebalance_timeout_ms: int = 30_000,
        heartbeat_interval_ms: int = 3000,
        assignors: Sequence[str] = ("range", "roundrobin"),
        fetch_max_wait_ms: int = 500,
        fetch_min_bytes: int = 1,
        fetch_max_bytes: int = 1024 * 1024,
        max_partition_fetch_bytes: int = 1024 * 1024,
        request_timeout: float = 30.0,
    ) -> None:
        if auto_offset_reset not in ("earliest", "latest", "none"):
            raise ValueError("auto_offset_reset must be earliest, latest or none")
        unknown = [a for a in assignors if a not in ASSIGNORS]
        if not assignors or unknown:
            raise ValueError(f"assignors must be among {sorted(ASSIGNORS)}")
        if heartbeat_interval_ms <= 0 or heartbeat_interval_ms >= session_timeout_ms:
            raise ValueError("need 0 < heartbeat_interval_ms < session_timeout_ms")
        self.client = Client(bootstrap, request_timeout=request_timeout)
        self.group_id = group_id
        self.client_id = client_id
        self.auto_offset_reset = auto_offset_reset
        self.fetch_max_wait = fetch_max_wait_ms / 1000
        self.fetch_min_bytes = fetch_min_bytes
        self.fetch_max_bytes = fetch_max_bytes
        self.max_partition_fetch_bytes = max_partition_fetch_bytes
        self.request_timeout = request_timeout
        self.enable_auto_commit = enable_auto_commit
        self.auto_commit_interval = auto_commit_interval_ms / 1000
        self.session_timeout_ms = session_timeout_ms
        self.rebalance_timeout_ms = rebalance_timeout_ms
        self.heartbeat_interval = heartbeat_interval_ms / 1000
        self.assignors = tuple(assignors)
        self.member_id = ""
        self.generation = -1
        self._subscription: frozenset[str] | None = None
        self._on_assign: RebalanceCallback | None = None
        self._on_revoke: RebalanceCallback | None = None
        self._rejoin = asyncio.Event()
        self._heartbeat: asyncio.Task[None] | None = None
        self._next_commit = 0.0
        self._assigned: set[TopicPartition] = set()
        self._positions: dict[TopicPartition, int] = {}
        self._buffers: dict[TopicPartition, collections.deque[ConsumerRecord]] = {}
        self._paused: set[TopicPartition] = set()
        self._closed = False

    async def __aenter__(self) -> Consumer:
        await self.client.connection()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    # -- assignment and positions --------------------------------------------

    def subscribe(
        self,
        topics: Iterable[str],
        *,
        on_assign: RebalanceCallback | None = None,
        on_revoke: RebalanceCallback | None = None,
    ) -> None:
        """Join ``group_id`` and read the partitions it assigns us.

        The callbacks run inside :meth:`poll`, before partitions are given
        up and after new ones arrive; ``on_revoke`` is the place to commit
        or flush work tied to the old assignment.
        """
        if not self.group_id:
            raise MQError(ErrorCode.INVALID_GROUP_ID, "subscribe needs a group_id")
        self._subscription = frozenset(topics)
        if not self._subscription:
            raise ValueError("subscribe to at least one topic")
        self._on_assign = on_assign
        self._on_revoke = on_revoke
        self._rejoin.set()

    def assign(self, partitions: Iterable[TopicPartition]) -> None:
        """Read exactly these partitions (no group membership)."""
        if self._subscription is not None:
            raise MQError(ErrorCode.INVALID_REQUEST, "cannot assign while subscribed")
        self._set_assignment(set(partitions))

    def _set_assignment(self, partitions: set[TopicPartition]) -> None:
        self._assigned = partitions
        self._positions = {
            tp: p for tp, p in self._positions.items() if tp in partitions
        }
        self._buffers = {tp: b for tp, b in self._buffers.items() if tp in partitions}
        self._paused &= partitions

    def assignment(self) -> set[TopicPartition]:
        return set(self._assigned)

    def pause(self, *partitions: TopicPartition) -> None:
        """Stop fetching from (and returning records of) these partitions."""
        for tp in partitions:
            if tp not in self._assigned:
                raise MQError(
                    ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, f"{tp} is not assigned"
                )
        self._paused.update(partitions)

    def resume(self, *partitions: TopicPartition) -> None:
        """Undo :meth:`pause`; unknown or unpaused partitions are ignored."""
        self._paused.difference_update(partitions)

    def paused(self) -> set[TopicPartition]:
        return set(self._paused)

    def _active(self) -> set[TopicPartition]:
        return self._assigned - self._paused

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
            if any(b for tp, b in self._buffers.items() if tp not in self._paused):
                return self._drain(max_records)
            remaining = deadline - loop.time()
            if remaining <= 0:
                return []
            if not self._active():
                await self._idle(remaining)
                continue
            await self._ensure_positions()
            await self._fetch(min(remaining, self.fetch_max_wait))

    async def _before_fetch(self) -> None:
        if self._subscription is not None:
            while self._rejoin.is_set():
                await self._rebalance()
        await self._maybe_auto_commit()

    async def _idle(self, wait: float) -> None:
        """Nothing to fetch: wait, but wake early if a rebalance starts."""
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(min(wait, self.fetch_max_wait)):
                await self._rejoin.wait()

    async def _fetch(self, wait: float) -> None:
        requested = {
            tp: self._positions[tp]
            for tp in sorted(self._active())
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
        """Fetch, abandoning the long-poll if a rebalance is signalled."""
        fetch = asyncio.ensure_future(
            self.client.call(
                m.ApiKey.FETCH,
                req,
                m.FetchResponse,
                time_limit=wait + self.request_timeout,
            )
        )
        rejoin = asyncio.ensure_future(self._rejoin.wait())
        try:
            await asyncio.wait({fetch, rejoin}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (fetch, rejoin):
                if not task.done():
                    task.cancel()
            await asyncio.gather(fetch, rejoin, return_exceptions=True)
        if fetch.cancelled():
            return None
        return fetch.result()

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
                if buffered and tp not in self._paused and len(out) < max_records:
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
        if self._subscription is None:
            return -1, ""
        return self.generation, self.member_id

    def _commit_failed(self, code: ErrorCode) -> None:
        if self._subscription is not None and code in _REJOIN:
            self._need_rejoin(code)

    async def _maybe_auto_commit(self) -> None:
        if not (self.group_id and self.enable_auto_commit and self._assigned):
            return
        now = asyncio.get_running_loop().time()
        if now < self._next_commit:
            return
        self._next_commit = now + self.auto_commit_interval
        try:
            await self.commit()
        except MQError as e:
            log.warning("auto-commit for %s failed: %s", self.group_id, e)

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

    # -- group membership ------------------------------------------------------

    def _need_rejoin(self, code: ErrorCode) -> None:
        if code is ErrorCode.UNKNOWN_MEMBER_ID:
            self.member_id = ""
            self.generation = -1
        self._rejoin.set()

    async def _rebalance(self) -> None:
        await self._revoke()
        try:
            await self._join_and_sync()
        except MQError as e:
            if e.code not in _REJOIN and not e.retriable:
                raise
            log.info("group %s: rejoining after %s", self.group_id, e.code.name)
            await asyncio.sleep(_REJOIN_BACKOFF)

    async def _revoke(self) -> None:
        """Give up the current assignment before rejoining."""
        owned = set(self._assigned)
        if owned and self.enable_auto_commit and self.generation >= 0:
            try:
                await self.commit()
            except MQError as e:
                log.warning("commit before rebalance failed: %s", e)
        self._set_assignment(set())
        if owned:
            await _invoke(self._on_revoke, owned)

    async def _join_and_sync(self) -> None:
        group_id = self.group_id or ""
        wait = self.rebalance_timeout_ms / 1000 + self.request_timeout
        subscription = encode_subscription(sorted(self._subscription or ()))
        joined = await self.client.call(
            m.ApiKey.JOIN_GROUP,
            m.JoinGroupRequest(
                group_id,
                self.session_timeout_ms,
                self.member_id,
                self.client_id,
                PROTOCOL_TYPE,
                [m.GroupProtocol(name, subscription) for name in self.assignors],
                self.rebalance_timeout_ms,
            ),
            m.JoinGroupResponse,
            time_limit=wait,
        )
        if joined.error:
            code = ErrorCode.parse(joined.error)
            self._need_rejoin(code)
            raise MQError(code, f"joining {group_id}")
        self.member_id, self.generation = joined.member_id, joined.generation
        plan = await self._plan(joined) if joined.leader_id == self.member_id else []
        synced = await self.client.call(
            m.ApiKey.SYNC_GROUP,
            m.SyncGroupRequest(group_id, self.generation, self.member_id, plan),
            m.SyncGroupResponse,
            time_limit=wait,
        )
        if synced.error:
            code = ErrorCode.parse(synced.error)
            self._need_rejoin(code)
            raise MQError(code, f"syncing {group_id}")
        owned = decode_assignment(synced.assignment)
        self._set_assignment({(t, p) for t, ps in owned.items() for p in ps})
        self._rejoin.clear()
        loop = asyncio.get_running_loop()
        self._next_commit = loop.time() + self.auto_commit_interval
        if self._heartbeat is None or self._heartbeat.done():
            self._heartbeat = asyncio.create_task(
                self._heartbeat_loop(), name="mq-heartbeat"
            )
        log.info(
            "group %s generation %d: assigned %s",
            group_id,
            self.generation,
            sorted(self._assigned),
        )
        await _invoke(self._on_assign, set(self._assigned))

    async def _plan(self, joined: m.JoinGroupResponse) -> list[m.SyncGroupAssignment]:
        """As leader, assign partitions to every member."""
        assignor = ASSIGNORS.get(joined.protocol or "")
        if assignor is None:
            raise MQError(ErrorCode.INCONSISTENT_GROUP_PROTOCOL, f"{joined.protocol}")
        subscriptions = {
            x.member_id: decode_subscription(x.metadata) for x in joined.members
        }
        topics = sorted({t for ts in subscriptions.values() for t in ts})
        meta = await self.client.call(
            m.ApiKey.METADATA, m.MetadataRequest(topics), m.MetadataResponse
        )
        counts = {t.name: t.partitions for t in meta.topics if not t.error}
        plan = assignor.assign(subscriptions, counts)
        return [
            m.SyncGroupAssignment(member, encode_assignment(plan.get(member, {})))
            for member in subscriptions
        ]

    async def _heartbeat_loop(self) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            if self._rejoin.is_set() or self.generation < 0 or not self.group_id:
                continue
            try:
                resp = await self.client.call(
                    m.ApiKey.HEARTBEAT,
                    m.HeartbeatRequest(self.group_id, self.generation, self.member_id),
                    m.HeartbeatResponse,
                )
            except MQError as e:
                log.debug("heartbeat failed: %s", e)
                continue
            code = ErrorCode.parse(resp.error)
            if code in _REJOIN:
                log.info("group %s: heartbeat says %s", self.group_id, code.name)
                self._need_rejoin(code)
            elif code is not ErrorCode.NONE:
                log.warning("group %s: heartbeat error %s", self.group_id, code.name)

    async def close(self) -> None:
        """Commit (with auto-commit), leave the group and disconnect."""
        if self._closed:
            return
        self._closed = True
        if self._heartbeat is not None:
            self._heartbeat.cancel()
            await asyncio.gather(self._heartbeat, return_exceptions=True)
        with contextlib.suppress(MQError):
            if self._subscription is not None and self.member_id and self.group_id:
                await self._revoke()
                await self.client.call(
                    m.ApiKey.LEAVE_GROUP,
                    m.LeaveGroupRequest(self.group_id, self.member_id),
                    m.LeaveGroupResponse,
                )
            elif self.group_id and self.enable_auto_commit and self._assigned:
                await self.commit()
        await self.client.close()


async def _invoke(
    callback: RebalanceCallback | None, partitions: set[TopicPartition]
) -> None:
    if callback is not None:
        result = callback(partitions)
        if inspect.isawaitable(result):
            await result
