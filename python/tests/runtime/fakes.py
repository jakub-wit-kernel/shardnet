# SPDX-License-Identifier: Apache-2.0
"""A scriptable stream transport and a recording handler.

``FakeTransport`` behaves like asyncio's selector transport where the
runtime depends on it: a write goes to the "kernel" until ``kernel_room``
runs out and is buffered after that, flow control calls
``pause_writing``/``resume_writing`` at the configured limits, ``close()``
waits for the buffer to drain, and ``abort()`` drops it. Tests drive it
synchronously, so every interleaving is deterministic.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from shardnet.runtime.connection import Connection
from shardnet.runtime.handler import Handler, PeerAddress
from shardnet.runtime.udp import DatagramEndpoint


class FakeTransport(asyncio.Transport):
    def __init__(self, protocol: asyncio.BufferedProtocol) -> None:
        super().__init__()
        self.protocol = protocol
        self.sent = bytearray()
        self.buffer = bytearray()
        self.kernel_room: int | None = None
        self.fail_writes = False
        self.closing = False
        self.lost = False
        self.reading = True
        self.high = 64 * 1024
        self.low = 16 * 1024
        self.protocol_paused = False

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        return ("127.0.0.1", 40000) if name == "peername" else default

    # -- writing ----------------------------------------------------------

    def write(self, data: bytes | bytearray | memoryview) -> None:
        if self.lost:
            return
        if self.fail_writes:
            self.closing = True
            return
        if not self.buffer:
            room = len(data) if self.kernel_room is None else self.kernel_room
            n = min(room, len(data))
            self.sent += data[:n]
            if self.kernel_room is not None:
                self.kernel_room -= n
            data = data[n:]
        self.buffer += data
        if len(self.buffer) > self.high and not self.protocol_paused:
            self.protocol_paused = True
            self.protocol.pause_writing()

    def drain(self, n: int | None = None) -> None:
        """The peer read ``n`` bytes (all if None): flush that much."""
        n = len(self.buffer) if n is None else min(n, len(self.buffer))
        self.sent += self.buffer[:n]
        del self.buffer[:n]
        if self.protocol_paused and len(self.buffer) <= self.low:
            self.protocol_paused = False
            self.protocol.resume_writing()
        if self.closing and not self.buffer:
            self._lose(None)

    def get_write_buffer_size(self) -> int:
        return len(self.buffer)

    def set_write_buffer_limits(
        self, high: int | None = None, low: int | None = None
    ) -> None:
        if high is not None:
            self.high = high
        self.low = low if low is not None else self.high // 4

    def get_write_buffer_limits(self) -> tuple[int, int]:
        return self.low, self.high

    # -- reading ----------------------------------------------------------

    def pause_reading(self) -> None:
        self.reading = False

    def resume_reading(self) -> None:
        self.reading = True

    def is_reading(self) -> bool:
        return self.reading

    def feed(self, data: bytes) -> None:
        """Deliver ``data`` the way asyncio does: into get_buffer()."""
        assert self.reading, "reads are paused"
        while data:
            buf = self.protocol.get_buffer(-1)
            n = min(len(buf), len(data))
            buf[:n] = data[:n]
            data = data[n:]
            self.protocol.buffer_updated(n)

    def feed_eof(self) -> None:
        if not self.protocol.eof_received():
            self.close()

    # -- closing ----------------------------------------------------------

    def is_closing(self) -> bool:
        return self.closing

    def close(self) -> None:
        if self.closing:
            return
        self.closing = True
        self.reading = False
        if not self.buffer:
            self._lose(None)

    def abort(self) -> None:
        self.closing = True
        self.buffer.clear()
        self._lose(None)

    def reset(self, exc: Exception | None = None) -> None:
        """The peer reset the connection."""
        self.closing = True
        self.buffer.clear()
        self._lose(exc or ConnectionResetError("reset by peer"))

    def _lose(self, exc: Exception | None) -> None:
        if not self.lost:
            self.lost = True
            self.protocol.connection_lost(exc)


class RecordingHandler(Handler):
    """Records callbacks; ``consume`` decides what on_data returns."""

    def __init__(
        self, consume: Callable[[Connection, memoryview | bytes], int] | None = None
    ) -> None:
        self.events: list[tuple[str, int]] = []
        self.data: list[bytes] = []
        self.datagrams: list[tuple[bytes, PeerAddress]] = []
        self.consume = consume

    def on_open(self, conn: Connection) -> None:
        self.events.append(("open", conn.id))

    def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
        self.data.append(bytes(data))
        if self.consume is None:
            conn.send(data)
            return len(data)
        return self.consume(conn, data)

    def on_close(self, conn: Connection) -> None:
        self.events.append(("close", conn.id))

    def on_datagram(
        self, endpoint: DatagramEndpoint, data: bytes, addr: PeerAddress
    ) -> None:
        self.datagrams.append((data, addr))
        endpoint.sendto(data, addr)

    def closes(self) -> int:
        return sum(1 for name, _ in self.events if name == "close")
