# SPDX-License-Identifier: Apache-2.0
"""The TCP server: connections, pipelining, backpressure and the cron.

Each connection is an :class:`asyncio.Protocol`. Received bytes go into a
sans-IO request parser; every complete command is executed synchronously
on the engine, so a command is atomic with respect to all others. The
replies of one read are concatenated into a single write, which is what
makes pipelining cheap.

Out-of-band output (pub/sub messages, a blocked command's reply) goes
through the same pending buffer, so it is ordered correctly relative to
replies still being assembled.

Backpressure: when the transport's write buffer passes its high-water
mark (the peer is not reading its replies), the connection stops reading
requests until the buffer drains, so a client cannot make the server
buffer unbounded replies. In the other direction, the bytes received
since the last complete command are capped by
``client-query-buffer-limit``: a client streaming an endless request is
disconnected instead of filling memory. A malformed request gets a ``-ERR Protocol
error`` reply and the connection is closed, as Redis does.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from typing import Any, Final, cast

from shardnet.common.errors import ProtocolError
from shardnet.common.log import get_logger
from shardnet.common.netutil import bind_tcp, format_address

from .config import KVConfig
from .engine import Engine
from .parser import DEFAULT_MAX_MULTIBULK_LEN, NEED_MORE, RespParser
from .registry import BLOCKED, NO_REPLY
from .resp import ReplyError, encode
from .session import Session

__all__ = ["Connection", "KVServer"]

log = get_logger("kv")

PREAUTH_MAX_BULK_LEN: Final = 16 * 1024
PREAUTH_MAX_MULTIBULK_LEN: Final = 10


def _peer(transport: asyncio.BaseTransport, name: str) -> str:
    info = transport.get_extra_info(name)
    if isinstance(info, tuple) and len(info) >= 2:
        return format_address(str(info[0]), int(info[1]))
    return str(info or "")


class Connection(asyncio.Protocol):
    """One client connection: parse, execute, reply."""

    def __init__(self, server: KVServer) -> None:
        self.server = server
        self.engine = server.engine
        self.parser = RespParser(
            requests=True, max_bulk_len=server.engine.config.proto_max_bulk_len
        )
        self.transport: asyncio.Transport | None = None
        self.session: Session | None = None
        self._pending: list[bytes] = []
        self._processing = False
        self._reading_paused = False
        self._closing = False
        self._preauth = False
        # Bytes received that are not yet part of an executed command.
        self._query_bytes = 0

    # -- asyncio.Protocol -------------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        transport = cast(asyncio.Transport, transport)
        self.transport = transport
        self.session = self.engine.open_session(
            addr=_peer(transport, "peername"),
            laddr=_peer(transport, "sockname"),
            deliver=self._deliver,
            close=self._close_from_engine,
            output_size=transport.get_write_buffer_size,
            input_size=lambda: self.parser.buffered,
            resume=self._resume,
        )
        if len(self.server.connections) >= self.engine.config.maxclients:
            self.engine.stats.connections_rejected += 1
            self._pending.append(b"-ERR max number of clients reached\r\n")
            self.close()
            return
        self.server.connections.add(self)
        self._set_limits(authenticated=self.session.authenticated)

    def _set_limits(self, *, authenticated: bool) -> None:
        # Until a client authenticates it may only send tiny commands, so an
        # anonymous peer cannot make the server buffer large requests.
        self._preauth = not authenticated
        if authenticated:
            self.parser.max_bulk_len = self.engine.config.proto_max_bulk_len
            self.parser.max_multibulk_len = DEFAULT_MAX_MULTIBULK_LEN
        else:
            self.parser.max_bulk_len = PREAUTH_MAX_BULK_LEN
            self.parser.max_multibulk_len = PREAUTH_MAX_MULTIBULK_LEN

    def data_received(self, data: bytes) -> None:
        if self._closing:
            return
        self._query_bytes += len(data)
        if self._query_bytes > self.engine.config.client_query_buffer_limit:
            log.warning(
                "closing client %s: query buffer over %d bytes",
                self.session.addr if self.session else "?",
                self.engine.config.client_query_buffer_limit,
            )
            self.engine.stats.query_limit_disconnects += 1
            self.abort()
            return
        self.parser.feed(data)
        self._process()

    def connection_lost(self, exc: Exception | None) -> None:
        self._closing = True
        self.server.forget(self)
        if self.session is not None:
            self.engine.close_session(self.session)

    def pause_writing(self) -> None:
        # The peer is not reading replies: stop reading its requests.
        if self.transport is not None and not self._reading_paused:
            self._reading_paused = True
            self.transport.pause_reading()

    def resume_writing(self) -> None:
        if self.transport is not None and self._reading_paused:
            self._reading_paused = False
            self.transport.resume_reading()
            # Requests may have been parked in the parser meanwhile.
            asyncio.get_running_loop().call_soon(self._process)

    # -- processing -------------------------------------------------------

    def _process(self) -> None:
        session = self.session
        if session is None or self._processing:
            return
        self._processing = True
        try:
            while not (self._closing or self._reading_paused or session.blocked):
                try:
                    argv = self.parser.gets()
                except ProtocolError as e:
                    self._pending.append(encode(ReplyError(f"ERR Protocol error: {e}")))
                    self.close()
                    break
                if argv is NEED_MORE:
                    break
                self._query_bytes = self.parser.buffered
                reply = self.engine.execute(session, argv)
                if reply is BLOCKED:
                    break
                if reply is not NO_REPLY:
                    self._pending.append(encode(reply, session.protocol))
                if session.authenticated and self._preauth:
                    self._set_limits(authenticated=True)
                if session.close_after_reply:
                    self.close()
                    break
        finally:
            self._processing = False
            self._flush()

    def _flush(self) -> None:
        if self._pending and self.transport is not None:
            self.engine.before_reply()
            data = b"".join(self._pending)
            self._pending.clear()
            if not self.transport.is_closing():
                self.transport.write(data)
                if self.session is not None:
                    self.engine.check_output_limits(self.session)

    def _resume(self) -> None:
        # Not inline: the caller is serving another client's command.
        asyncio.get_running_loop().call_soon(self._process)

    def _deliver(self, reply: Any) -> None:
        session = self.session
        if session is None or self._closing:
            return
        self._pending.append(encode(reply, session.protocol))
        if not self._processing:
            self._flush()

    def _close_from_engine(self, abort: bool) -> None:
        if abort:
            self.abort()
        else:
            self.close()

    def close(self) -> None:
        """Write what is pending, then close the connection."""
        if self._closing:
            return
        self._closing = True
        if self.session is not None:
            self.session.closing = True
        self._flush()
        if self.transport is not None:
            self.transport.close()

    def abort(self) -> None:
        """Close immediately, discarding unsent output."""
        self._closing = True
        self._pending.clear()
        if self.transport is not None:
            self.transport.abort()


class KVServer:
    """The key-value service: a listener, connections and the cron task."""

    def __init__(
        self,
        config: KVConfig,
        engine: Engine | None = None,
        *,
        on_shutdown: Callable[[], None] | None = None,
    ) -> None:
        """``on_shutdown`` is called when a client sends SHUTDOWN; without
        it the command is refused."""
        self.config = config
        self.engine = engine if engine is not None else Engine(config)
        self.engine.shutdown_hook = on_shutdown
        self.connections: set[Connection] = set()
        self._all_closed = asyncio.Event()
        self._server: asyncio.Server | None = None
        self._cron: asyncio.Task[None] | None = None
        self.port = config.port

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        # Load before listening: clients must never see a partial dataset.
        self.engine.persistence.start()
        sock = bind_tcp(self.config.host, self.config.port)
        self.port = sock.getsockname()[1]
        self._server = await loop.create_server(lambda: Connection(self), sock=sock)
        self.engine.blocking.schedule = loop.call_later
        self._cron = asyncio.create_task(self._run_cron(), name="kv-cron")
        log.info("kv listening on %s", format_address(self.config.host, self.port))

    def forget(self, conn: Connection) -> None:
        self.connections.discard(conn)
        if not self.connections:
            self._all_closed.set()

    async def _run_cron(self) -> None:
        while True:
            await asyncio.sleep(1.0 / self.config.hz)
            try:
                self.engine.cron()
            except Exception:
                log.exception("kv cron failed")

    async def stop(self, drain: float) -> None:
        """Stop accepting, let replies drain for ``drain`` s, then close."""
        if self._server is not None:
            self._server.close()
        if self._cron is not None:
            self._cron.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._cron
        if self.connections:
            self._all_closed.clear()
            for conn in list(self.connections):
                conn.close()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._all_closed.wait(), drain)
        for conn in list(self.connections):
            conn.abort()
        if self._server is not None:
            await self._server.wait_closed()
        await self.engine.persistence.shutdown()
