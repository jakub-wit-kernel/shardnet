# SPDX-License-Identifier: Apache-2.0
"""Producer: batching, partitioning, acknowledgements and retries.

:meth:`Producer.send` picks a partition (key hash, round-robin for null
keys, or an explicit one), appends the record to that partition's queue
and returns a future for its offset. Each partition has one sender task
that drains its queue into record batches: a batch goes out when it
reaches ``max_batch_bytes`` or its oldest record has waited
``linger_ms``, whichever comes first, so a busy producer sends full
batches and an idle one adds at most ``linger_ms`` of latency.

Because a partition has at most one batch in flight, retries cannot
reorder records within a partition. Retriable errors (lost connection,
timeouts, a broker shutting down) are retried ``retries`` times with
exponential backoff; a retried batch may be appended twice if the first
attempt succeeded but its response was lost (at-least-once delivery).

``max_buffered_bytes`` bounds memory: :meth:`send` waits for space
rather than queueing without limit.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from dataclasses import dataclass, field

from shardnet.common.log import get_logger

from . import messages as m
from .client import Client, expect
from .clock import Clock, wall_ms
from .errors import ErrorCode, MQError
from .partitioner import Partitioner
from .records import Header, build_batch

__all__ = ["Producer", "RecordMetadata"]

log = get_logger("mq.producer")

# Rough per-record framing overhead inside a batch (varints, attributes).
_RECORD_OVERHEAD = 24
_MAX_BACKOFF = 2.0


@dataclass(frozen=True)
class RecordMetadata:
    """Where an acknowledged record landed (offset -1 with acks=0)."""

    topic: str
    partition: int
    offset: int
    timestamp: int


@dataclass(eq=False)
class _Pending:
    key: bytes | None
    value: bytes | None
    headers: Sequence[Header]
    timestamp: int
    size: int
    future: asyncio.Future[RecordMetadata] = field(repr=False)


class _PartitionQueue:
    """Records waiting for one partition, and the task that sends them."""

    def __init__(self, producer: Producer, topic: str, partition: int) -> None:
        self.producer = producer
        self.topic = topic
        self.partition = partition
        self.records: list[_Pending] = []
        self.size = 0
        self.oldest = 0.0
        self.wake = asyncio.Event()
        self.task = asyncio.create_task(
            self._run(), name=f"mq-send-{topic}-{partition}"
        )

    def add(self, record: _Pending) -> None:
        if not self.records:
            self.oldest = asyncio.get_running_loop().time()
            self.wake.set()
        self.records.append(record)
        self.size += record.size
        if self.size >= self.producer.max_batch_bytes:
            self.wake.set()

    async def _run(self) -> None:
        producer = self.producer
        loop = asyncio.get_running_loop()
        while True:
            if not self.records:
                if producer.closing:
                    return
                self.wake.clear()
                await self.wake.wait()
                continue
            urgent = (
                self.size >= producer.max_batch_bytes
                or producer.flushing
                or producer.closing
            )
            remaining = self.oldest + producer.linger - loop.time()
            if not urgent and remaining > 0:
                self.wake.clear()
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(remaining):
                        await self.wake.wait()
                continue
            await self._send(self._take())

    def _take(self) -> list[_Pending]:
        """The oldest records that fit one batch (always at least one)."""
        taken = 0
        size = 0
        for record in self.records:
            if taken and size + record.size > self.producer.max_batch_bytes:
                break
            taken += 1
            size += record.size
        batch, self.records = self.records[:taken], self.records[taken:]
        self.size -= size
        if self.records:
            self.oldest = asyncio.get_running_loop().time()
        return batch

    async def _send(self, batch: list[_Pending]) -> None:
        producer = self.producer
        try:
            base = await producer._send_batch(self.topic, self.partition, batch)
        except MQError as e:
            for record in batch:
                if not record.future.done():
                    record.future.set_exception(e)
        else:
            for i, record in enumerate(batch):
                offset = -1 if base < 0 else base + i
                if not record.future.done():
                    record.future.set_result(
                        RecordMetadata(
                            self.topic, self.partition, offset, record.timestamp
                        )
                    )
        finally:
            await producer._release(sum(r.size for r in batch))


class Producer:
    """Asynchronous, batching producer for one broker."""

    def __init__(
        self,
        bootstrap: str,
        *,
        acks: int = m.ACKS_LEADER,
        linger_ms: int = 5,
        max_batch_bytes: int = 64 * 1024,
        max_buffered_bytes: int = 32 * 1024 * 1024,
        retries: int = 5,
        retry_backoff_ms: int = 50,
        request_timeout: float = 30.0,
        clock: Clock = wall_ms,
    ) -> None:
        if acks not in (m.ACKS_NONE, m.ACKS_LEADER, m.ACKS_ALL):
            raise ValueError("acks must be 0, 1 or -1")
        if max_batch_bytes <= 0 or max_buffered_bytes < max_batch_bytes:
            raise ValueError("need 0 < max_batch_bytes <= max_buffered_bytes")
        if retries < 0 or linger_ms < 0 or retry_backoff_ms < 0:
            raise ValueError("retries, linger_ms and retry_backoff_ms must be >= 0")
        self.client = Client(bootstrap, request_timeout=request_timeout)
        self.acks = acks
        self.linger = linger_ms / 1000
        self.max_batch_bytes = max_batch_bytes
        self.max_buffered_bytes = max_buffered_bytes
        self.retries = retries
        self.retry_backoff = retry_backoff_ms / 1000
        self.request_timeout = request_timeout
        self.clock = clock
        self.partitioner = Partitioner()
        self.flushing = False
        self.closing = False
        self._queues: dict[tuple[str, int], _PartitionQueue] = {}
        self._partitions: dict[str, int] = {}
        self._buffered = 0
        self._space = asyncio.Condition()
        self._outstanding: set[asyncio.Future[RecordMetadata]] = set()

    async def __aenter__(self) -> Producer:
        await self.client.connection()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    async def partition_count(self, topic: str, *, refresh: bool = False) -> int:
        """Partitions of ``topic`` from cached metadata."""
        if refresh or topic not in self._partitions:
            resp = await self.client.call(
                m.ApiKey.METADATA, m.MetadataRequest([topic]), m.MetadataResponse
            )
            (meta,) = resp.topics
            if meta.error:
                raise MQError(ErrorCode.parse(meta.error), topic)
            self._partitions[topic] = meta.partitions
        return self._partitions[topic]

    async def send(
        self,
        topic: str,
        value: bytes | None,
        *,
        key: bytes | None = None,
        headers: Sequence[Header] = (),
        partition: int | None = None,
        timestamp: int | None = None,
    ) -> asyncio.Future[RecordMetadata]:
        """Queue a record; the returned future resolves once it is acknowledged."""
        if self.closing:
            raise MQError(ErrorCode.NETWORK_ERROR, "producer is closed")
        count = await self.partition_count(topic)
        if partition is None:
            partition = self.partitioner.partition(topic, key, count)
        elif not 0 <= partition < count:
            raise MQError(
                ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, f"{topic} has {count} partitions"
            )
        size = (
            len(key or b"")
            + len(value or b"")
            + sum(len(k) + len(v or b"") + 4 for k, v in headers)
            + _RECORD_OVERHEAD
        )
        await self._reserve(size)
        future: asyncio.Future[RecordMetadata] = (
            asyncio.get_running_loop().create_future()
        )
        self._outstanding.add(future)
        future.add_done_callback(self._outstanding.discard)
        record = _Pending(
            key,
            value,
            tuple(headers),
            self.clock() if timestamp is None else timestamp,
            size,
            future,
        )
        queue = self._queues.get((topic, partition))
        if queue is None:
            queue = self._queues[topic, partition] = _PartitionQueue(
                self, topic, partition
            )
        queue.add(record)
        return future

    async def send_and_wait(
        self,
        topic: str,
        value: bytes | None,
        *,
        key: bytes | None = None,
        headers: Sequence[Header] = (),
        partition: int | None = None,
        timestamp: int | None = None,
    ) -> RecordMetadata:
        """Send one record and wait for its acknowledgement."""
        future = await self.send(
            topic,
            value,
            key=key,
            headers=headers,
            partition=partition,
            timestamp=timestamp,
        )
        return await future

    async def _reserve(self, size: int) -> None:
        async with self._space:
            await self._space.wait_for(
                lambda: (
                    self._buffered == 0
                    or self._buffered + size <= self.max_buffered_bytes
                )
            )
            self._buffered += size

    async def _release(self, size: int) -> None:
        async with self._space:
            self._buffered -= size
            self._space.notify_all()

    async def _send_batch(
        self, topic: str, partition: int, batch: list[_Pending]
    ) -> int:
        """Send one batch, retrying retriable errors; return its base offset."""
        data = build_batch([(r.key, r.value, r.headers, r.timestamp) for r in batch])
        req = m.ProduceRequest(
            self.acks,
            int(self.request_timeout * 1000),
            [m.ProduceTopic(topic, [m.ProducePartition(partition, data)])],
        )
        attempt = 0
        while True:
            try:
                return await self._produce(req)
            except MQError as e:
                if not e.retriable or attempt >= self.retries:
                    raise
                attempt += 1
                delay = min(self.retry_backoff * 2 ** (attempt - 1), _MAX_BACKOFF)
                log.info(
                    "retrying produce to %s/%d (%s), attempt %d in %.0f ms",
                    topic,
                    partition,
                    e.code.name,
                    attempt,
                    delay * 1000,
                )
                await asyncio.sleep(delay)

    async def _produce(self, req: m.ProduceRequest) -> int:
        if self.acks == m.ACKS_NONE:
            await self.client.request(m.ApiKey.PRODUCE, req, expect_response=False)
            return -1
        resp = expect(
            await self.client.request(m.ApiKey.PRODUCE, req), m.ProduceResponse
        )
        result = resp.topics[0].partitions[0]
        if result.error:
            raise MQError(ErrorCode.parse(result.error), f"{req.topics[0].name}")
        return result.base_offset

    async def flush(self) -> None:
        """Send everything queued now and wait until it is acknowledged."""
        if not self._outstanding:
            return
        self.flushing = True
        try:
            for queue in self._queues.values():
                queue.wake.set()
            await asyncio.gather(*self._outstanding, return_exceptions=True)
        finally:
            self.flushing = False

    async def close(self) -> None:
        """Flush, stop the sender tasks and close the connection."""
        if not self.closing:
            await self.flush()
            self.closing = True
            for queue in self._queues.values():
                queue.wake.set()
            await asyncio.gather(*(q.task for q in self._queues.values()))
        await self.client.close()
