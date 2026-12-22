# SPDX-License-Identifier: Apache-2.0
"""The broker service: TCP connections, request dispatch and lifecycle.

Each connection runs a read loop that feeds a :class:`FrameDecoder` and
starts one task per request, so a long-polling fetch or a JoinGroup that
waits for a rebalance does not hold up the heartbeats and commits
pipelined behind it. Responses carry the request id and may go out of
order. At most ``max_inflight`` requests per connection run at once;
past that the read loop stops reading, and TCP flow control pushes back
on the client instead of the broker queueing without bound.

Limits: ``max_connections`` (excess connections are closed at once),
``max_frame_bytes`` (a larger frame is a protocol error that closes the
connection) and ``idle_timeout`` for connections with nothing in flight.

Shutdown (``stop(drain)``): stop accepting, stop reading requests, wake
long polls and release group waiters so in-flight requests finish
quickly, wait up to ``drain`` seconds for them, then close connections
and flush the logs and the offset store.
"""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import os
from dataclasses import dataclass

from shardnet.common.errors import ShardnetError
from shardnet.common.log import get_logger
from shardnet.common.netutil import bind_tcp

from . import messages as m
from .clock import Clock, monotonic_ms, wall_ms
from .codec import Frame, FrameDecoder, FrameError, encode_frame
from .config import FRAME_HEADROOM, BrokerConfig
from .coordinator import GroupCoordinator
from .errors import ErrorCode, MQError
from .handlers import Handlers
from .offsets import OffsetStore
from .schema import Struct
from .topics import TopicManager

__all__ = ["Broker", "ClientInfo"]

log = get_logger("mq.broker")

_READ_CHUNK = 64 * 1024


@dataclass(frozen=True)
class ClientInfo:
    """What a handler may know about the connection a request came from."""

    host: str
    port: int


class _Connection:
    def __init__(
        self, broker: Broker, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.broker = broker
        self.reader = reader
        self.writer = writer
        peer = writer.get_extra_info("peername") or ("?", 0)
        self.client = ClientInfo(str(peer[0]), int(peer[1]))
        self.tasks: set[asyncio.Task[None]] = set()
        # Fetches are pure waits; they are cancelled when the peer leaves.
        self.polls: set[asyncio.Task[None]] = set()
        self._slots = asyncio.Semaphore(broker.config.max_inflight)

    async def serve(self) -> None:
        try:
            await self._read_loop()
        except (ConnectionError, OSError) as e:
            log.debug("connection from %s:%d failed: %s", *self.client_addr, e)
        if self.broker.closing:
            return  # Broker.stop() drains and closes us.
        for task in self.polls:
            task.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.close()

    @property
    def client_addr(self) -> tuple[str, int]:
        return self.client.host, self.client.port

    async def _read_loop(self) -> None:
        cfg = self.broker.config
        decoder = FrameDecoder(cfg.max_frame_bytes)
        while True:
            try:
                async with asyncio.timeout(cfg.idle_timeout):
                    data = await self.reader.read(_READ_CHUNK)
            except TimeoutError:
                if self.tasks:
                    continue
                log.debug("closing idle connection from %s:%d", *self.client_addr)
                return
            if not data:
                return
            try:
                frames = decoder.feed(data)
            except FrameError as e:
                log.warning("protocol error from %s:%d: %s", *self.client_addr, e)
                return
            for frame in frames:
                if frame.is_response:
                    log.warning("client %s:%d sent a response frame", *self.client_addr)
                    return
                await self._slots.acquire()
                task = asyncio.create_task(self._handle(frame))
                self.tasks.add(task)
                if frame.api_key == m.ApiKey.FETCH:
                    self.polls.add(task)
                task.add_done_callback(self._done)

    def _done(self, task: asyncio.Task[None]) -> None:
        self.tasks.discard(task)
        self.polls.discard(task)
        self._slots.release()

    async def _handle(self, frame: Frame) -> None:
        response = await self.broker.dispatch(frame, self.client)
        if response is None or self.writer.is_closing():
            return
        try:
            data = encode_frame(response, self.broker.config.max_frame_bytes)
        except FrameError as e:
            log.warning("response to request %d too large: %s", frame.request_id, e)
            data = encode_frame(
                m.error_response(
                    frame, ErrorCode.UNKNOWN_SERVER_ERROR, "response too large"
                )
            )
        try:
            self.writer.write(data)
            await self.writer.drain()
        except (ConnectionError, OSError):
            self.reader.feed_eof()

    async def close(self) -> None:
        self.writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await self.writer.wait_closed()


class Broker:
    """A single-node broker. Implements the ``Service`` protocol."""

    def __init__(
        self,
        config: BrokerConfig,
        *,
        wall_clock: Clock = wall_ms,
        monotonic_clock: Clock = monotonic_ms,
    ) -> None:
        self.config = config
        self.closing = False
        self.topics = TopicManager(
            config.data_dir,
            config.topic_defaults,
            max_partitions=config.max_partitions,
            max_batch_limit=config.max_frame_bytes - FRAME_HEADROOM,
            clock=wall_clock,
        )
        self.offsets = OffsetStore(
            config.data_dir / "offsets",
            fsync=config.groups.offsets_fsync,
            compact_min_entries=config.groups.offsets_compact_entries,
            clock=wall_clock,
        )
        self.groups = GroupCoordinator(
            self.offsets,
            config.groups,
            partition_exists=self._partition_exists,
            clock=monotonic_clock,
        )
        self.handlers = Handlers(self)
        self._connections: set[_Connection] = set()
        self._server: asyncio.Server | None = None
        self._maintenance: asyncio.Task[None] | None = None
        self._lock_fd = -1
        self._shutdown_waiters: set[asyncio.Future[None]] = set()
        self.address: tuple[str, int] = (config.host, config.port)

    def _partition_exists(self, topic: str, partition: int) -> bool:
        found = self.topics.get(topic)
        return found is not None and 0 <= partition < len(found.partitions)

    @property
    def port(self) -> int:
        return self.address[1]

    async def start(self) -> None:
        cfg = self.config
        cfg.data_dir.mkdir(parents=True, exist_ok=True)
        self._lock_data_dir()
        try:
            self.topics.load()
            self.offsets.open()
            sock = bind_tcp(cfg.host, cfg.port, reuse_port=False)
            self._server = await asyncio.start_server(
                self._on_connection, sock=sock, limit=_READ_CHUNK
            )
        except BaseException:
            await self.topics.close()
            self.offsets.close()
            self._unlock_data_dir()
            raise
        self.address = sock.getsockname()[:2]
        self.groups.start()
        self._maintenance = asyncio.create_task(self._maintain(), name="mq-maintenance")
        log.info("broker listening on %s:%d, data in %s", *self.address, cfg.data_dir)

    def _lock_data_dir(self) -> None:
        fd = os.open(self.config.data_dir / ".lock", os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            raise ShardnetError(
                f"data directory {self.config.data_dir} is in use by another broker"
            ) from None
        self._lock_fd = fd

    def _unlock_data_dir(self) -> None:
        if self._lock_fd >= 0:
            os.close(self._lock_fd)
            self._lock_fd = -1

    async def _maintain(self) -> None:
        while True:
            await asyncio.sleep(self.config.maintenance_interval)
            await self.topics.maintain()

    async def _on_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if self.closing or len(self._connections) >= self.config.max_connections:
            log.warning(
                "refusing connection from %s: %d connections open",
                writer.get_extra_info("peername"),
                len(self._connections),
            )
            writer.close()
            return
        conn = _Connection(self, reader, writer)
        self._connections.add(conn)
        try:
            await conn.serve()
        finally:
            if not self.closing:
                self._connections.discard(conn)

    @property
    def connection_count(self) -> int:
        return len(self._connections)

    @property
    def inflight_requests(self) -> int:
        """Requests being handled, including parked long polls and joins."""
        return sum(len(conn.tasks) for conn in self._connections)

    async def dispatch(self, frame: Frame, client: ClientInfo) -> Frame | None:
        """Run one request; return the response frame (None for acks=0)."""
        try:
            result = await self._run(frame, client)
        except MQError as e:
            return m.error_response(frame, e.code, e.message)
        except Exception as e:
            log.exception("request %d (API %d) failed", frame.request_id, frame.api_key)
            return m.error_response(frame, ErrorCode.UNKNOWN_SERVER_ERROR, str(e))
        return None if result is None else m.encode_response(frame, result)

    async def _run(self, frame: Frame, client: ClientInfo) -> Struct | None:
        spec, body = m.decode_request(frame)
        if self.closing:
            raise MQError(ErrorCode.BROKER_SHUTTING_DOWN, "broker is shutting down")
        handler = self.handlers.table.get(spec.key)
        if handler is None:
            raise MQError(ErrorCode.INVALID_REQUEST, f"{spec.key.name} is not served")
        return await handler(body, client, frame.api_version)

    def watch_shutdown(self, waiter: asyncio.Future[None]) -> bool:
        """Resolve ``waiter`` when the broker starts stopping.

        Returns False (and registers nothing) if it already has.
        """
        if self.closing:
            return False
        self._shutdown_waiters.add(waiter)
        return True

    def unwatch_shutdown(self, waiter: asyncio.Future[None]) -> None:
        self._shutdown_waiters.discard(waiter)

    async def delete_topic(self, name: str) -> None:
        await self.topics.delete(name)
        await self.groups.topic_deleted(name)

    async def stop(self, drain: float) -> None:
        if self.closing:
            return
        self.closing = True
        if self._server is not None:
            self._server.close()
        for conn in self._connections:
            conn.reader.feed_eof()
        for waiter in self._shutdown_waiters:
            if not waiter.done():
                waiter.set_result(None)
        self._shutdown_waiters.clear()
        await self.groups.shutdown()
        tasks = [t for conn in self._connections for t in conn.tasks]
        if tasks:
            log.info("draining %d request(s) for up to %.1fs", len(tasks), drain)
            _, pending = await asyncio.wait(tasks, timeout=drain)
            for task in pending:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        for conn in self._connections:
            await conn.close()
        self._connections.clear()
        if self._maintenance is not None:
            self._maintenance.cancel()
            await asyncio.gather(self._maintenance, return_exceptions=True)
        await self.topics.close()
        self.offsets.close()
        self._unlock_data_dir()
        log.info("broker stopped")
