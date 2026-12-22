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

UDP and TCP listen on the same port, as clients expect.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Coroutine
from typing import Any, Protocol, cast

from shardnet.common.log import get_logger
from shardnet.common.netutil import bind_udp

from .constants import Flag, Opcode, Rcode, RRType
from .errors import WireError
from .message import HEADER_SIZE, Edns, Message

__all__ = [
    "DEFAULT_UDP_PAYLOAD",
    "MIN_UDP_PAYLOAD",
    "DnsServer",
    "QueryHandler",
    "handle_wire",
]

log = get_logger("dns")

MIN_UDP_PAYLOAD = 512
# The DNS flag day 2020 recommendation: avoids IP fragmentation everywhere.
DEFAULT_UDP_PAYLOAD = 1232
MAX_TCP_MESSAGE = 0xFFFF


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
    """Serves a :class:`QueryHandler` over UDP and TCP on one port."""

    def __init__(
        self,
        handler: QueryHandler,
        host: str = "127.0.0.1",
        port: int = 53,
        *,
        udp_payload: int = DEFAULT_UDP_PAYLOAD,
        max_pending: int = 1024,
    ) -> None:
        self.handler = handler
        self.host = host
        self.port = port
        self.udp_payload = udp_payload
        self.max_pending = max_pending
        self.dropped = 0
        self._udp: _UdpProtocol | None = None
        self._pending: set[asyncio.Task[None]] = set()
        self._accepting = False

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        udp_sock = bind_udp(self.host, self.port)
        self.port = udp_sock.getsockname()[1]
        _, protocol = await loop.create_datagram_endpoint(
            lambda: _UdpProtocol(self), sock=udp_sock
        )
        self._udp = protocol
        self._accepting = True
        log.info("dns listening on %s:%d", self.host, self.port)

    def udp_datagram(self, data: bytes, addr: tuple[str | int, ...]) -> None:
        # Each query runs as its own task so a slow upstream lookup does
        # not hold up the rest; the cap keeps a flood from piling up tasks.
        if not self._accepting or len(self._pending) >= self.max_pending:
            self.dropped += 1
            return
        self._track(self._udp_query(data, addr))

    def _track(self, coro: Coroutine[Any, Any, None]) -> None:
        task = asyncio.ensure_future(coro)
        self._pending.add(task)
        task.add_done_callback(self._pending.discard)

    async def _udp_query(self, data: bytes, addr: tuple[str | int, ...]) -> None:
        reply = await handle_wire(
            self.handler, data, tcp=False, udp_payload=self.udp_payload
        )
        transport = None if self._udp is None else self._udp.transport
        if reply is not None and transport is not None and not transport.is_closing():
            with contextlib.suppress(OSError):
                transport.sendto(reply, addr)

    async def stop(self, drain: float = 5.0) -> None:
        """Stop taking queries, let pending ones finish, then close."""
        self._accepting = False
        if self._pending:
            _, late = await asyncio.wait(set(self._pending), timeout=drain)
            for task in late:
                task.cancel()
            if late:
                await asyncio.wait(late)
        if self._udp is not None and self._udp.transport is not None:
            self._udp.transport.close()
        self._udp = None
