# SPDX-License-Identifier: Apache-2.0
"""UDP echo connections with loss detection by timeout.

Like ``snbench``, each "connection" is a connected UDP socket, and the
server is expected to echo every datagram. The first 8 bytes of a
request carry a sequence tag, so a reply is matched to its request even
when replies arrive late or out of order. A request with no reply after
``udp_loss`` seconds is counted as lost (not as an error) and its slot is
freed for the next request; a reply that arrives after that is ignored.

The C client stores its send timestamp in those 8 bytes; any value
works, since the server only echoes them back.
"""

from __future__ import annotations

import asyncio
import struct
import time
from typing import cast

from .conn import Clock, Conn, ConnListener
from .stats import ErrorKind, Recorder

__all__ = ["DatagramConn", "open_datagram"]

_TAG = struct.Struct("<Q")


class DatagramConn(asyncio.DatagramProtocol):
    """One connected UDP socket with tagged requests in flight."""

    def __init__(
        self,
        size: int,
        recorder: Recorder,
        listener: ConnListener,
        *,
        loss_ns: int,
        clock: Clock = time.monotonic_ns,
        registry: set[Conn] | None = None,
    ) -> None:
        if size < _TAG.size:
            raise ValueError(f"UDP requests need at least {_TAG.size} bytes")
        self._payload = bytearray(b"r" * size)
        self._recorder = recorder
        self._listener = listener
        self._loss_ns = loss_ns
        self._clock = clock
        self._registry = registry
        self._transport: asyncio.DatagramTransport | None = None
        self._pending: dict[int, tuple[int, int]] = {}  # tag -> (intended, sent)
        self._next_tag = 0
        self._alive = False
        self._closing = False
        self.late = 0  # replies that arrived after their request was lost

    @property
    def alive(self) -> bool:
        return self._alive and not self._closing

    @property
    def pending(self) -> int:
        return len(self._pending)

    def send(self, intended_ns: int, count: int = 1) -> None:
        if not self.alive or self._transport is None:
            return
        now = self._clock()
        for _ in range(count):
            tag = self._next_tag
            self._next_tag += 1
            _TAG.pack_into(self._payload, 0, tag)
            self._pending[tag] = (intended_ns, now)
            self._transport.sendto(bytes(self._payload))

    def expire(self, now_ns: int) -> None:
        cutoff = now_ns - self._loss_ns
        lost = [tag for tag, (_, sent) in self._pending.items() if sent < cutoff]
        if not lost:
            return
        for tag in lost:
            del self._pending[tag]
        self._recorder.record_lost(len(lost), now_ns)
        self._listener.on_capacity(self, len(lost))

    def close(self) -> None:
        self._closing = True
        if self._transport is not None:
            self._transport.close()

    # -- asyncio.DatagramProtocol --------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._transport = cast(asyncio.DatagramTransport, transport)
        self._alive = True
        if self._registry is not None:
            self._registry.add(self)

    def datagram_received(self, data: bytes, addr: tuple[str | object, ...]) -> None:
        if len(data) < _TAG.size:
            return  # not one of ours
        entry = self._pending.pop(_TAG.unpack_from(data)[0], None)
        if entry is None:
            self.late += 1
            return
        now = self._clock()
        self._recorder.record(now - entry[0], now)
        self._recorder.record_bytes(len(data), now)
        self._listener.on_capacity(self, 1)

    def error_received(self, exc: Exception) -> None:
        # On a connected socket, ICMP port unreachable surfaces here as
        # ECONNREFUSED. The request stays pending and is later lost.
        self._recorder.record_error(ErrorKind.CONNECT)

    def connection_lost(self, exc: Exception | None) -> None:
        was_alive = self._alive
        self._alive = False
        self._pending.clear()
        self._transport = None
        if self._registry is not None:
            self._registry.discard(self)
        if was_alive:
            self._listener.on_closed(self)


async def open_datagram(
    host: str,
    port: int,
    size: int,
    recorder: Recorder,
    listener: ConnListener,
    *,
    loss_timeout: float,
    clock: Clock = time.monotonic_ns,
    registry: set[Conn] | None = None,
) -> DatagramConn:
    """A connected UDP endpoint to ``host:port``."""
    loop = asyncio.get_running_loop()
    loss_ns = int(loss_timeout * 1e9)
    _, conn = await loop.create_datagram_endpoint(
        lambda: DatagramConn(
            size,
            recorder,
            listener,
            loss_ns=loss_ns,
            clock=clock,
            registry=registry,
        ),
        remote_addr=(host, port),
    )
    return conn
