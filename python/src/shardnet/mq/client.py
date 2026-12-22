# SPDX-License-Identifier: Apache-2.0
"""Client-side connection: request multiplexing and version negotiation.

:class:`BrokerConnection` is one TCP connection. Each request gets a
fresh request id and a future; a reader task matches responses to
futures by id, so any number of requests (a long-polling fetch, a
heartbeat, a commit) can be outstanding at once and may complete in any
order. On connect the client asks for the broker's ``API_VERSIONS`` and
from then on speaks, per API, the highest version both sides support.

:class:`Client` adds lazy connection and transparent reconnection, and
is what the producer, consumer and admin clients build on. Errors are
raised as :class:`MQError`; a lost connection is ``NETWORK_ERROR``,
which is retriable.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
from typing import TypeVar

from shardnet.common.log import get_logger
from shardnet.common.netutil import parse_address

from . import messages as m
from .codec import (
    DEFAULT_MAX_FRAME_BYTES,
    Frame,
    FrameDecoder,
    FrameError,
    encode_frame,
)
from .config import DEFAULT_PORT
from .errors import ErrorCode, MQError
from .schema import Struct

__all__ = ["BrokerConnection", "Client", "expect"]

log = get_logger("mq.client")

R = TypeVar("R", bound=Struct)


def expect(response: Struct | None, kind: type[R]) -> R:
    """Narrow a decoded response to the type its API promises."""
    if not isinstance(response, kind):
        raise MQError(ErrorCode.CORRUPT_MESSAGE, f"expected {kind.__name__}")
    return response


_READ_CHUNK = 64 * 1024


class BrokerConnection:
    """One multiplexed connection to the broker."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._max_frame = max_frame_bytes
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future[Frame]] = {}
        self._versions: dict[m.ApiKey, int] = {m.ApiKey.API_VERSIONS: 0}
        self._error: MQError | None = None
        self._read_task = asyncio.create_task(self._read_loop(), name="mq-client-read")

    @classmethod
    async def connect(
        cls,
        host: str,
        port: int,
        *,
        connect_timeout: float = 10.0,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    ) -> BrokerConnection:
        """Connect and negotiate API versions."""
        try:
            async with asyncio.timeout(connect_timeout):
                reader, writer = await asyncio.open_connection(
                    host, port, limit=_READ_CHUNK
                )
        except (OSError, TimeoutError) as e:
            raise MQError(
                ErrorCode.NETWORK_ERROR, f"cannot connect to {host}:{port}: {e}"
            ) from None
        conn = cls(reader, writer, max_frame_bytes=max_frame_bytes)
        try:
            await conn._negotiate(connect_timeout)
        except BaseException:
            await conn.close()
            raise
        return conn

    async def _negotiate(self, time_limit: float) -> None:
        resp = expect(
            await self.request(
                m.ApiKey.API_VERSIONS, m.ApiVersionsRequest(), time_limit=time_limit
            ),
            m.ApiVersionsResponse,
        )
        for entry in resp.apis:
            try:
                key = m.ApiKey(entry.api_key)
            except ValueError:
                continue  # an API this client does not know
            spec = m.APIS[key]
            high = min(spec.max_version, entry.max_version)
            if high >= max(spec.min_version, entry.min_version):
                self._versions[key] = high

    def version(self, key: m.ApiKey) -> int | None:
        """Negotiated version of ``key``, or None if the broker lacks it."""
        return self._versions.get(key)

    @property
    def closed(self) -> bool:
        return self._error is not None

    async def _read_loop(self) -> None:
        decoder = FrameDecoder(self._max_frame)
        reason = "connection closed by the broker"
        try:
            while True:
                data = await self._reader.read(_READ_CHUNK)
                if not data:
                    break
                for frame in decoder.feed(data):
                    waiter = self._pending.pop(frame.request_id, None)
                    if waiter is not None and not waiter.done():
                        waiter.set_result(frame)
        except FrameError as e:
            reason = f"protocol error: {e}"
        except (ConnectionError, OSError) as e:
            reason = f"connection lost: {e}"
        self._fail(MQError(ErrorCode.NETWORK_ERROR, reason))

    def _fail(self, error: MQError) -> None:
        if self._error is None:
            self._error = error
        pending, self._pending = self._pending, {}
        for waiter in pending.values():
            if not waiter.done():
                waiter.set_exception(error)
        self._writer.close()

    async def request(
        self,
        key: m.ApiKey,
        body: Struct,
        *,
        time_limit: float | None = 30.0,
        expect_response: bool = True,
    ) -> Struct | None:
        """Send one request and wait for its decoded response.

        ``expect_response=False`` is for requests the broker does not answer
        (produce with acks=0); it returns None once the frame is written.
        """
        if self._error is not None:
            raise self._error
        version = self._versions.get(key)
        if version is None:
            raise MQError(
                ErrorCode.UNSUPPORTED_VERSION, f"broker does not serve {key.name}"
            )
        rid = next(self._ids) & 0xFFFFFFFF
        frame = encode_frame(m.encode_request(key, version, rid, body), self._max_frame)
        waiter: asyncio.Future[Frame] | None = None
        if expect_response:
            waiter = asyncio.get_running_loop().create_future()
            self._pending[rid] = waiter
        try:
            self._writer.write(frame)
            await self._writer.drain()
            if waiter is None:
                return None
            async with asyncio.timeout(time_limit):
                response = await waiter
        except TimeoutError:
            raise MQError(
                ErrorCode.REQUEST_TIMED_OUT,
                f"{key.name} got no response in {time_limit}s",
            ) from None
        except (ConnectionError, OSError) as e:
            self._fail(MQError(ErrorCode.NETWORK_ERROR, f"send failed: {e}"))
            raise self._error or MQError(ErrorCode.NETWORK_ERROR) from None
        finally:
            self._pending.pop(rid, None)
        return m.decode_response(response, m.APIS[key], version)

    async def close(self) -> None:
        self._fail(MQError(ErrorCode.NETWORK_ERROR, "connection closed"))
        self._read_task.cancel()
        with contextlib.suppress(asyncio.CancelledError, ConnectionError, OSError):
            await self._read_task
        with contextlib.suppress(ConnectionError, OSError):
            await self._writer.wait_closed()


class Client:
    """A lazily connected, self-healing handle on the broker."""

    def __init__(
        self,
        bootstrap: str,
        *,
        connect_timeout: float = 10.0,
        request_timeout: float = 30.0,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
    ) -> None:
        address = parse_address(bootstrap, DEFAULT_PORT)
        self.host, self.port = address.host, address.port
        self.connect_timeout = connect_timeout
        self.request_timeout = request_timeout
        self.max_frame_bytes = max_frame_bytes
        self._conn: BrokerConnection | None = None
        self._connecting = asyncio.Lock()
        self._closed = False

    async def connection(self) -> BrokerConnection:
        """The live connection, (re)connecting if needed."""
        if self._closed:
            raise MQError(ErrorCode.NETWORK_ERROR, "client is closed")
        async with self._connecting:
            if self._conn is None or self._conn.closed:
                if self._conn is not None:
                    await self._conn.close()
                    log.info("reconnecting to %s:%d", self.host, self.port)
                self._conn = await BrokerConnection.connect(
                    self.host,
                    self.port,
                    connect_timeout=self.connect_timeout,
                    max_frame_bytes=self.max_frame_bytes,
                )
            return self._conn

    async def request(
        self,
        key: m.ApiKey,
        body: Struct,
        *,
        time_limit: float | None = None,
        expect_response: bool = True,
    ) -> Struct | None:
        """Send a request; ``time_limit`` defaults to ``request_timeout``."""
        conn = await self.connection()
        return await conn.request(
            key,
            body,
            time_limit=self.request_timeout if time_limit is None else time_limit,
            expect_response=expect_response,
        )

    async def call(
        self,
        key: m.ApiKey,
        body: Struct,
        kind: type[R],
        *,
        time_limit: float | None = None,
    ) -> R:
        """:meth:`request`, checking the response is a ``kind``."""
        return expect(await self.request(key, body, time_limit=time_limit), kind)

    async def close(self) -> None:
        self._closed = True
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
