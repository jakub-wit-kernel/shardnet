# SPDX-License-Identifier: Apache-2.0
"""One TCP connection: an asyncio buffered protocol with the C conn API.

Reads go straight into the worker's shared scratch buffer
(:class:`asyncio.BufferedProtocol`), and the handler sees a view of it.
Only bytes the handler leaves unconsumed are copied into the connection's
own buffer, which is dropped again as soon as it empties, so an idle
connection holds no buffers at all.

State machine, as in ``server.c``::

    OPEN --close()--> CLOSING --(output flushed)--> FINAL --> DEAD
      \\--error / abort / limit / timeout ---------> FINAL --> DEAD

A peer FIN (half-close) moves an open connection to ``CLOSING`` too:
nothing more will arrive, but everything already queued is delivered
before the socket closes.

``FINAL`` is the window in which ``on_close`` runs. ``send()`` raises and
``close()`` is a no-op there, and the close path is never re-entered.
"""

from __future__ import annotations

import asyncio
import enum
from typing import Any

from shardnet.common.errors import ShardnetError
from shardnet.common.log import get_logger

from .handler import CLOSE, PeerAddress
from .shard import Shard

__all__ = ["Connection", "ConnectionClosedError", "State"]

log = get_logger("runtime")


class ConnectionClosedError(ShardnetError, ConnectionError):
    """``send()`` on a connection that is closing or already closed."""


class State(enum.Enum):
    OPEN = "open"
    CLOSING = "closing"
    FINAL = "final"
    DEAD = "dead"


class Connection(asyncio.BufferedProtocol):
    """A connection accepted by a worker. Handlers receive these."""

    __slots__ = (
        "_in",
        "_opened",
        "_peer_eof",
        "_queued",
        "_read_paused",
        "_shard",
        "_state",
        "_transport",
        "id",
        "peer",
        "user",
    )

    def __init__(self, shard: Shard) -> None:
        self._shard = shard
        self._transport: asyncio.Transport | None = None
        self._state = State.OPEN
        self._in: bytearray | None = None
        self._queued = 0
        self._opened = 0.0
        self._read_paused = False
        self._peer_eof = False
        self.id = 0
        """Unique per server: the worker index in the top 16 bits."""
        self.peer: PeerAddress | None = None
        self.user: Any = None
        """Free slot for the application's per-connection state."""

    def __repr__(self) -> str:
        return f"<Connection {self.id:x} {self._state.value} peer={self.peer}>"

    # ---- public API --------------------------------------------------------

    @property
    def worker(self) -> int:
        """Index of the worker that owns this connection."""
        return self._shard.index

    @property
    def state(self) -> State:
        return self._state

    @property
    def pending_in(self) -> int:
        """Input bytes the handler has not consumed yet."""
        return 0 if self._in is None else len(self._in)

    @property
    def pending_out(self) -> int:
        """Output bytes queued but not yet accepted by the kernel."""
        if self._transport is None or self._state is State.DEAD:
            return 0
        return self._transport.get_write_buffer_size()

    @property
    def writable(self) -> bool:
        """Open and not backed up: more output will not grow the queue past
        ``max_pending_out``. See ``Handler.on_writable``."""
        return self._state is State.OPEN and not self._read_paused

    @property
    def peer_eof(self) -> bool:
        """Whether the peer has half-closed its side."""
        return self._peer_eof

    @property
    def read_paused(self) -> bool:
        """Whether backpressure has stopped reading from the peer."""
        return self._read_paused

    @property
    def opened_at(self) -> float:
        """When the connection was accepted, on the worker's clock."""
        return self._opened

    @property
    def bytes_queued(self) -> int:
        """Every byte handed to :meth:`send` so far."""
        return self._queued

    def get_extra_info(self, name: str, default: Any = None) -> Any:
        """Transport details: ``"socket"``, ``"sockname"``, ``"peername"``..."""
        if self._transport is None:
            return default
        return self._transport.get_extra_info(name, default)

    def send(self, data: bytes | bytearray | memoryview) -> None:
        """Queue ``data``; the kernel gets it directly when nothing is queued.

        Raises :class:`ConnectionClosedError` if the connection is closing.
        A send that fails on a broken socket closes the connection (running
        ``on_close`` before this returns) and raises.
        """
        if self._state is not State.OPEN or self._transport is None:
            raise ConnectionClosedError(
                f"connection {self.id:x} is {self._state.value}"
            )
        if not data:
            return
        # The transport may keep a reference to what it cannot send yet
        # (it does on 3.12+), and handlers usually pass a view of the
        # worker's read buffer, which the next read overwrites.
        if not isinstance(data, bytes):
            data = bytes(data)
        transport = self._transport
        transport.write(data)
        self._queued += len(data)
        self._shard.touch(self)
        if transport.is_closing():
            self._destroy("send error")
            raise ConnectionClosedError(f"connection {self.id:x}: send failed")

    def close(self) -> None:
        """Close once every queued byte has been sent. Idempotent.

        Reading stops at once; ``on_close`` runs when the output has been
        flushed (immediately if nothing is queued).
        """
        if self._state is not State.OPEN:
            return
        self._state = State.CLOSING
        self._in = None
        if self._transport is None:
            self._destroy("local close")
            return
        # The transport flushes its buffer first, then reports the loss.
        self._transport.close()

    def abort(self) -> None:
        """Close now, discarding queued output."""
        self._destroy("abort")

    # ---- asyncio protocol callbacks ---------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        if not isinstance(transport, asyncio.Transport):
            raise TypeError("Connection needs a stream transport")
        shard = self._shard
        if not shard.admit():
            self._state = State.DEAD
            transport.abort()
            return
        self._transport = transport
        # Backpressure with hysteresis, as in the C engine: stop reading
        # once more than max_pending_out is queued, resume at half.
        limit = shard.config.max_pending_out
        transport.set_write_buffer_limits(high=limit, low=limit // 2)
        self.id = shard.next_id()
        self.peer = transport.get_extra_info("peername")
        self._opened = shard.clock()
        shard.register(self)
        log.debug("conn %x open peer=%s", self.id, self.peer)
        try:
            shard.handler.on_open(self)
        except Exception:
            log.exception("on_open failed for conn %x", self.id)
            self._destroy("handler error")

    def get_buffer(self, sizehint: int) -> memoryview:
        return self._shard.scratch

    def buffer_updated(self, nbytes: int) -> None:
        if self._state is not State.OPEN:
            return
        shard = self._shard
        shard.stats.bytes_in += nbytes
        shard.touch(self)
        chunk = shard.scratch[:nbytes]
        pending = self._in
        if pending is None:
            data = chunk
        else:
            pending += chunk
            data = memoryview(pending)
        try:
            used = shard.handler.on_data(self, data)
        except ConnectionClosedError:
            self._destroy("send error")
            return
        except Exception:
            log.exception("on_data failed for conn %x", self.id)
            self._destroy("handler error")
            return
        if not self._is_open():
            # Closed or closing inside the handler: input no longer matters.
            self._in = None
            return
        if (
            isinstance(used, bool)
            or not isinstance(used, int)
            or not (0 <= used <= len(data))
        ):
            if used != CLOSE:
                log.error("on_data consumed %r of %d bytes", used, len(data))
            self._destroy("handler")
            return
        if pending is None:
            if used < nbytes:
                self._in = bytearray(chunk[used:])
        else:
            self._consume_pending(pending, data, used)
        if self._in is not None and len(self._in) > shard.config.max_pending_in:
            # A peer that sends what the handler never consumes must not
            # grow our memory without bound.
            log.warning(
                "conn %x: %d unconsumed input bytes, closing", self.id, len(self._in)
            )
            self._destroy("input limit")

    def eof_received(self) -> bool:
        self._peer_eof = True
        self.close()
        # Keep the transport: close() is already flushing it.
        return True

    def pause_writing(self) -> None:
        if self._read_paused:
            return
        self._read_paused = True
        self._shard.stats.read_pauses += 1
        if self._state is State.OPEN and self._transport is not None:
            self._transport.pause_reading()

    def resume_writing(self) -> None:
        if not self._read_paused:
            return
        self._read_paused = False
        if self._state is not State.OPEN or self._transport is None:
            return
        self._transport.resume_reading()
        try:
            self._shard.handler.on_writable(self)
        except ConnectionClosedError:
            self._destroy("send error")
        except Exception:
            log.exception("on_writable failed for conn %x", self.id)
            self._destroy("handler error")

    def connection_lost(self, exc: Exception | None) -> None:
        if exc is not None:
            self._destroy(f"error: {exc}")
        elif self._state is State.CLOSING:
            self._destroy("peer eof" if self._peer_eof else "local close")
        else:
            self._destroy("hangup")

    # ---- internals ----------------------------------------------------------

    def _is_open(self) -> bool:
        # A method, not an inline test: handlers change the state behind
        # the type checker's back.
        return self._state is State.OPEN

    def _consume_pending(self, pending: bytearray, view: memoryview, used: int) -> None:
        try:
            view.release()
            del pending[:used]
        except BufferError:
            # The handler kept a view of the old buffer; leave it to them.
            self._in = pending[used:]
        if not self._in:
            self._in = None

    def _destroy(self, why: str) -> None:
        """Run ``on_close`` once, update counters and drop the transport."""
        if self._state is State.FINAL or self._state is State.DEAD:
            return
        # on_close may call send() or close(). A send can fail on a reset
        # socket and would close again from inside on_close, so FINAL
        # rejects both until the connection is gone.
        self._state = State.FINAL
        shard = self._shard
        try:
            shard.handler.on_close(self)
        except ConnectionClosedError:
            log.debug("conn %x: send from on_close rejected", self.id)
        except Exception:
            log.exception("on_close failed for conn %x", self.id)
        log.debug("conn %x closed (%s)", self.id, why)
        transport = self._transport
        # Counted before the transport goes, so that once the peer sees the
        # close the stats already agree.
        unsent = transport.get_write_buffer_size() if transport is not None else 0
        shard.unregister(self, self._queued - unsent)
        self._in = None
        self._state = State.DEAD
        if transport is not None:
            transport.abort()
