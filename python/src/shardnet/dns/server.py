# SPDX-License-Identifier: Apache-2.0
"""DNS over UDP and TCP for any query handler.

:class:`DnsServer` owns the sockets and the protocol hygiene shared by
every kind of DNS service; what an answer contains is the business of a
:class:`QueryHandler` (the authority, the forwarder, or both).
:func:`handle_wire` sits between the two. It decodes the query, answers
malformed ones with FORMERR, unsupported opcodes with NOTIMP and unknown
EDNS versions with BADVERS, never answers a response (so two servers
cannot be made to bounce packets at each other), and sizes the reply
for the transport: 512 bytes over plain UDP, the client's advertised
EDNS size (clamped to ours) with EDNS, and 64 KiB over TCP.

UDP and TCP listen on the same port, as clients expect. An optional
:class:`.ratelimit.RateLimiter` caps UDP responses per client network
to blunt reflection attacks.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections import Counter
from collections.abc import Coroutine
from dataclasses import dataclass, field
from typing import Any, Protocol, cast

from shardnet.common.log import get_logger
from shardnet.common.netutil import bind_tcp, bind_udp

from .constants import Flag, Opcode, Rcode, RRType, rcode_to_text
from .errors import WireError
from .message import HEADER_SIZE, Edns, Message
from .ratelimit import RateLimiter

__all__ = [
    "DEFAULT_UDP_PAYLOAD",
    "MIN_UDP_PAYLOAD",
    "DnsServer",
    "QueryHandler",
    "ServerStats",
    "bind_pair",
    "handle_wire",
]

log = get_logger("dns")

MIN_UDP_PAYLOAD = 512
# The DNS flag day 2020 recommendation: avoids IP fragmentation everywhere.
DEFAULT_UDP_PAYLOAD = 1232
MAX_TCP_MESSAGE = 0xFFFF


def _truncated_reply(data: bytes) -> bytes | None:
    """An empty TC response to a query, or None if it is not one."""
    try:
        query = Message.from_wire(data)
    except WireError:
        return None
    if Flag.QR in query.flags:
        return None
    response = query.make_response()
    response.flags |= Flag.TC
    return response.to_wire()


def bind_pair(host: str, port: int) -> tuple[socket.socket, socket.socket]:
    """A TCP listener and a UDP socket on the same port.

    With port 0 the kernel picks a free TCP port, but the same UDP port
    may belong to someone else; try a few times before giving up.
    """
    attempts = 1 if port else 16
    while True:
        attempts -= 1
        tcp_sock = bind_tcp(host, port)
        try:
            return tcp_sock, bind_udp(host, tcp_sock.getsockname()[1])
        except OSError:
            tcp_sock.close()
            if attempts <= 0:
                raise


class QueryHandler(Protocol):
    """Produces the response to a well-formed, single-question query."""

    async def resolve(self, query: Message) -> Message: ...


def _error_from_header(data: bytes, rcode: int) -> Message | None:
    """A bare error response built from the raw header alone."""
    word = int.from_bytes(data[2:4], "big")
    if word & Flag.QR:
        return None
    return Message(
        id=int.from_bytes(data[:2], "big"),
        flags=Flag.QR | (Flag(word) & Flag.RD),
        opcode=(word >> 11) & 0xF,
        rcode=rcode,
    )


async def handle_wire(
    handler: QueryHandler,
    data: bytes,
    *,
    tcp: bool,
    udp_payload: int = DEFAULT_UDP_PAYLOAD,
) -> bytes | None:
    """The wire response to the wire query ``data``, or None to stay silent."""
    if len(data) < HEADER_SIZE:
        return None  # not even an ID to answer to
    try:
        query = Message.from_wire(data)
    except WireError as e:
        log.debug("malformed query: %s", e)
        response = _error_from_header(data, Rcode.FORMERR)
        return None if response is None else response.to_wire()
    if Flag.QR in query.flags:
        return None
    response = await _respond(handler, query)
    if query.edns is not None:
        response.edns = Edns(payload=udp_payload, dnssec_ok=query.edns.dnssec_ok)
    if tcp:
        limit = MAX_TCP_MESSAGE
    elif query.edns is None:
        limit = MIN_UDP_PAYLOAD
    else:
        limit = max(MIN_UDP_PAYLOAD, min(query.edns.payload, udp_payload))
    return response.to_wire(limit)


async def _respond(handler: QueryHandler, query: Message) -> Message:
    response = query.make_response()
    if query.opcode != Opcode.QUERY:
        response.rcode = Rcode.NOTIMP
        return response
    if len(query.questions) != 1:
        response.rcode = Rcode.FORMERR
        return response
    if query.edns is not None and query.edns.version > 0:
        response.rcode = Rcode.BADVERS  # RFC 6891 section 6.1.3
        return response
    if query.question.rrtype in (RRType.AXFR, RRType.IXFR, RRType.OPT):
        response.rcode = Rcode.REFUSED  # zone transfers are not offered
        return response
    try:
        return await handler.resolve(query)
    except Exception:
        log.exception("handler failed for %s", query.question.to_text())
        response.rcode = Rcode.SERVFAIL
        return response


@dataclass
class ServerStats:
    """Counters for one server: queries, response codes, drops."""

    udp_queries: int = 0
    tcp_queries: int = 0
    truncated: int = 0
    unanswered: int = 0
    dropped: int = 0
    rate_limited: int = 0
    rcodes: Counter[str] = field(default_factory=Counter)

    def record(self, tcp: bool, reply: bytes | None) -> None:
        if tcp:
            self.tcp_queries += 1
        else:
            self.udp_queries += 1
        if reply is None:
            self.unanswered += 1
            return
        # The header is enough: rcode in the low bits, TC in the flags.
        self.rcodes[rcode_to_text(reply[3] & 0xF)] += 1
        if reply[2] & (Flag.TC >> 8):
            self.truncated += 1

    def to_dict(self) -> dict[str, object]:
        return {
            "udp_queries": self.udp_queries,
            "tcp_queries": self.tcp_queries,
            "truncated": self.truncated,
            "unanswered": self.unanswered,
            "dropped": self.dropped,
            "rate_limited": self.rate_limited,
            "rcodes": dict(sorted(self.rcodes.items())),
        }


class _UdpProtocol(asyncio.DatagramProtocol):
    def __init__(self, server: DnsServer) -> None:
        self.server = server
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = cast(asyncio.DatagramTransport, transport)

    def datagram_received(self, data: bytes, addr: tuple[str | int, ...]) -> None:
        self.server.udp_datagram(data, addr)

    def error_received(self, exc: Exception) -> None:
        log.debug("udp error: %s", exc)


class DnsServer:
    """Serves a :class:`QueryHandler` over UDP and TCP on one port.

    TCP connections may carry any number of queries (RFC 7766); each is
    answered before the next is read. A connection is closed after
    ``tcp_idle_timeout`` seconds without a complete query, so idle or
    trickling clients cannot hold slots, and at most ``max_connections``
    are served at once. ``stop()`` drains: it stops reading new queries,
    lets those already being answered finish, then closes everything.
    """

    def __init__(
        self,
        handler: QueryHandler,
        host: str = "127.0.0.1",
        port: int = 53,
        *,
        udp_payload: int = DEFAULT_UDP_PAYLOAD,
        max_pending: int = 1024,
        max_connections: int = 256,
        tcp_idle_timeout: float = 10.0,
        rate_limiter: RateLimiter | None = None,
        slip: int = 2,
    ) -> None:
        self.handler = handler
        self.host = host
        self.port = port
        self.udp_payload = udp_payload
        self.max_pending = max_pending
        self.max_connections = max_connections
        self.tcp_idle_timeout = tcp_idle_timeout
        self.rate_limiter = rate_limiter
        self.slip = slip
        self.stats = ServerStats()
        self._udp: _UdpProtocol | None = None
        self._tcp: asyncio.Server | None = None
        self._pending: set[asyncio.Task[Any]] = set()
        self._connections: set[asyncio.Task[Any]] = set()
        self._accepting = False

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        tcp_sock, udp_sock = bind_pair(self.host, self.port)
        self.port = tcp_sock.getsockname()[1]
        try:
            _, protocol = await loop.create_datagram_endpoint(
                lambda: _UdpProtocol(self), sock=udp_sock
            )
            self._udp = protocol
            self._tcp = await asyncio.start_server(self._tcp_client, sock=tcp_sock)
        except BaseException:
            # Half a server is worse than none: release both sockets so a
            # retry (or another process) can have the port.
            if self._udp is not None and self._udp.transport is not None:
                self._udp.transport.close()
            self._udp = None
            udp_sock.close()
            tcp_sock.close()
            raise
        self._accepting = True
        log.info("dns listening on %s:%d (udp+tcp)", self.host, self.port)

    def udp_datagram(self, data: bytes, addr: tuple[str | int, ...]) -> None:
        # Each query runs as its own task so a slow upstream lookup does
        # not hold up the rest; the cap keeps a flood from piling up tasks.
        if not self._accepting or len(self._pending) >= self.max_pending:
            self.stats.dropped += 1
            return
        if self.rate_limiter is not None and not self.rate_limiter.allow(str(addr[0])):
            self.stats.rate_limited += 1
            # "Slip": answer every slip-th limited query with an empty
            # truncated reply. A real client retries over TCP, which is not
            # limited; a reflection victim gets a tiny packet at most.
            if self.slip and self.stats.rate_limited % self.slip == 0:
                reply = _truncated_reply(data)
                if reply is not None:
                    self._send(reply, addr)
            return
        self._track(self._udp_query(data, addr))

    def _send(self, reply: bytes, addr: tuple[str | int, ...]) -> None:
        transport = None if self._udp is None else self._udp.transport
        if transport is not None and not transport.is_closing():
            with contextlib.suppress(OSError):
                transport.sendto(reply, addr)

    def _track(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.ensure_future(coro)
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)

    async def _udp_query(self, data: bytes, addr: tuple[str | int, ...]) -> None:
        reply = await handle_wire(
            self.handler, data, tcp=False, udp_payload=self.udp_payload
        )
        self.stats.record(False, reply)
        if reply is not None:
            self._send(reply, addr)

    async def _tcp_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        task = asyncio.current_task()
        if not self._accepting or len(self._connections) >= self.max_connections:
            self.stats.dropped += 1
            writer.close()
            return
        if task is not None:
            self._connections.add(task)
        try:
            while self._accepting:
                async with asyncio.timeout(self.tcp_idle_timeout):
                    length = int.from_bytes(await reader.readexactly(2), "big")
                    data = await reader.readexactly(length)
                reply = await self._tcp_query(data)
                if reply is None:
                    break
                writer.write(len(reply).to_bytes(2, "big") + reply)
                async with asyncio.timeout(self.tcp_idle_timeout):
                    await writer.drain()
        except (TimeoutError, asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            if task is not None:
                self._connections.discard(task)
            writer.close()

    async def _tcp_query(self, data: bytes) -> bytes | None:
        # Run as a tracked task so stop() waits for it like a UDP query.
        task = asyncio.ensure_future(
            handle_wire(self.handler, data, tcp=True, udp_payload=self.udp_payload)
        )
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)
        reply = await asyncio.shield(task)
        self.stats.record(True, reply)
        return reply

    async def stop(self, drain: float = 5.0) -> None:
        """Stop taking queries, let pending ones finish, then close."""
        self._accepting = False
        if self._tcp is not None:
            self._tcp.close()
        if self._pending:
            _, late = await asyncio.wait(set(self._pending), timeout=drain)
            for task in late:
                task.cancel()
            if late:
                await asyncio.wait(late)
        for task in list(self._connections):
            task.cancel()
        if self._connections:
            await asyncio.wait(set(self._connections))
        if self._tcp is not None:
            await self._tcp.wait_closed()
            self._tcp = None
        if self._udp is not None and self._udp.transport is not None:
            self._udp.transport.close()
        self._udp = None
        log.info("dns stopped: %s", self.stats.to_dict())
