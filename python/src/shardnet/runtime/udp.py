# SPDX-License-Identifier: Apache-2.0
"""A worker's UDP socket: datagrams in, replies out, no flow control.

Each worker binds its own ``SO_REUSEPORT`` UDP socket, so the kernel
spreads flows across workers as it does for TCP. UDP has no flow
control and dropping is the protocol's own answer to overload, so the
endpoint drops rather than queues:

- a datagram longer than ``udp_max_datagram`` is dropped and counted
  (the C engine sees these as ``MSG_TRUNC``);
- a reply is dropped when asyncio already holds ``max_pending_out``
  bytes of unsent datagrams, so a peer that floods us with requests
  while our socket buffer is full cannot grow memory without bound;
- a reply the kernel refuses is counted as dropped as well.
"""

from __future__ import annotations

import asyncio
from typing import cast

from shardnet.common.log import get_logger

from .handler import PeerAddress
from .shard import Shard

__all__ = ["DatagramEndpoint"]

log = get_logger("runtime")


class DatagramEndpoint(asyncio.DatagramProtocol):
    """The UDP side of one worker. Passed to ``Handler.on_datagram``."""

    def __init__(self, shard: Shard) -> None:
        self._shard = shard
        self._transport: asyncio.DatagramTransport | None = None
        self._send_errors = 0
        self._closed = asyncio.get_running_loop().create_future()

    @property
    def worker(self) -> int:
        """Index of the worker that owns this socket."""
        return self._shard.index

    @property
    def pending_out(self) -> int:
        """Bytes of datagrams asyncio holds because the kernel was full."""
        return 0 if self._transport is None else _buffered(self._transport)

    def sendto(self, data: bytes | bytearray | memoryview, addr: PeerAddress) -> bool:
        """Send one datagram; returns False (and counts a drop) if it was not."""
        stats = self._shard.stats
        transport = self._transport
        if (
            transport is None
            or transport.is_closing()
            or _buffered(transport) >= self._shard.config.max_pending_out
        ):
            stats.udp_dropped += 1
            return False
        errors = self._send_errors
        try:
            transport.sendto(data, addr)
        except (OSError, ValueError, TypeError) as e:
            log.debug("udp sendto %s: %s", addr, e)
            stats.udp_dropped += 1
            return False
        # asyncio reports a synchronous send failure through error_received.
        if self._send_errors != errors:
            return False
        stats.udp_out += 1
        return True

    def close(self) -> None:
        if self._transport is not None:
            self._transport.close()
        elif not self._closed.done():
            self._closed.set_result(None)

    async def wait_closed(self) -> None:
        await asyncio.shield(self._closed)

    # ---- asyncio protocol callbacks ---------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        # No isinstance check: on 3.11 the selector datagram transport does
        # not derive from asyncio.DatagramTransport.
        self._transport = cast(asyncio.DatagramTransport, transport)

    def datagram_received(self, data: bytes, addr: PeerAddress) -> None:
        shard = self._shard
        if len(data) > shard.config.udp_max_datagram:
            shard.stats.udp_dropped += 1
            return
        shard.stats.udp_in += 1
        try:
            shard.handler.on_datagram(self, data, addr)
        except Exception:
            log.exception("on_datagram failed for a datagram from %s", addr)

    def error_received(self, exc: Exception) -> None:
        self._send_errors += 1
        self._shard.stats.udp_dropped += 1
        log.debug("udp error: %s", exc)

    def connection_lost(self, exc: Exception | None) -> None:
        self._transport = None
        if not self._closed.done():
            self._closed.set_result(None)


def _buffered(transport: asyncio.DatagramTransport) -> int:
    # Selector datagram transports have this, but the abstract
    # DatagramTransport does not declare it.
    size = getattr(transport, "get_write_buffer_size", None)
    return int(size()) if callable(size) else 0
