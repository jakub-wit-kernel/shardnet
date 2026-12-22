# SPDX-License-Identifier: Apache-2.0
"""In-process fake DNS servers for transport, forwarder and client tests.

A :class:`FakeUpstream` listens on UDP and TCP on 127.0.0.1 and hands
every decoded query to a script function. The script returns what to
send back: a Message, raw bytes, a list of either (sent in order, so a
bogus packet can precede the real one), or None for silence. Tests wait
for queries with :meth:`FakeUpstream.wait_for_queries`, never by sleeping.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import cast

from shardnet.common.netutil import bind_tcp, bind_udp
from shardnet.dns.constants import Flag, Rcode, RRType
from shardnet.dns.errors import WireError
from shardnet.dns.message import Message, ResourceRecord
from shardnet.dns.transport import Server

Reply = Message | bytes | list[Message | bytes] | None


@dataclass
class Received:
    query: Message
    transport: str
    addr: tuple[str, int]


Script = Callable[[Received], Reply | Awaitable[Reply]]


def answer(
    *records: str, rcode: int = Rcode.NOERROR, flags: Flag | None = None
) -> Script:
    """A script that answers every query with ``records`` (text form)."""

    def script(rx: Received) -> Reply:
        resp = rx.query.make_response()
        resp.flags |= Flag.RA
        if flags is not None:
            resp.flags |= flags
        resp.rcode = rcode
        for text in records:
            rr = ResourceRecord.from_text(text)
            (resp.authority if rr.rrtype == RRType.SOA else resp.answer).append(rr)
        return resp

    return script


@dataclass
class FakeUpstream:
    script: Script
    received: list[Received] = field(default_factory=list)
    _udp: asyncio.DatagramTransport | None = None
    _tcp: asyncio.Server | None = None
    _changed: asyncio.Condition = field(default_factory=asyncio.Condition)
    port: int = 0

    @property
    def server(self) -> Server:
        return Server("127.0.0.1", self.port)

    async def start(self) -> FakeUpstream:
        loop = asyncio.get_running_loop()
        tcp_sock = bind_tcp("127.0.0.1", 0, reuse_port=False)
        self.port = tcp_sock.getsockname()[1]
        udp_sock = bind_udp("127.0.0.1", self.port, reuse_port=False)
        self._udp, _ = await loop.create_datagram_endpoint(
            lambda: _UdpSide(self), sock=udp_sock
        )
        self._tcp = await asyncio.start_server(self._tcp_client, sock=tcp_sock)
        return self

    async def stop(self) -> None:
        if self._udp is not None:
            self._udp.close()
        if self._tcp is not None:
            self._tcp.close()
            await self._tcp.wait_closed()

    async def __aenter__(self) -> FakeUpstream:
        return await self.start()

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    async def wait_for_queries(self, count: int, time_limit: float = 5.0) -> None:
        async with asyncio.timeout(time_limit), self._changed:
            await self._changed.wait_for(lambda: len(self.received) >= count)

    async def reply_to(self, rx: Received) -> list[bytes]:
        self.received.append(rx)
        async with self._changed:
            self._changed.notify_all()
        reply = self.script(rx)
        if asyncio.iscoroutine(reply) or isinstance(reply, asyncio.Future):
            reply = await reply
        if reply is None:
            return []
        items = reply if isinstance(reply, list) else [reply]
        return [i.to_wire() if isinstance(i, Message) else i for i in items]  # type: ignore[union-attr]

    async def _tcp_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        peer = writer.get_extra_info("peername")
        try:
            while True:
                length = int.from_bytes(await reader.readexactly(2), "big")
                query = Message.from_wire(await reader.readexactly(length))
                for data in await self.reply_to(Received(query, "tcp", peer)):
                    writer.write(len(data).to_bytes(2, "big") + data)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError, WireError):
            pass
        finally:
            writer.close()

    def spoof(self, data: bytes, addr: tuple[str, int]) -> None:
        """Send ``data`` to ``addr`` from a different source port."""
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.bind(("127.0.0.1", 0))
            s.sendto(data, addr)


class _UdpSide(asyncio.DatagramProtocol):
    def __init__(self, owner: FakeUpstream) -> None:
        self.owner = owner
        self.transport: asyncio.DatagramTransport | None = None
        self.tasks: set[asyncio.Task[None]] = set()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = cast(asyncio.DatagramTransport, transport)

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            query = Message.from_wire(data)
        except WireError:
            return
        task = asyncio.ensure_future(self._reply(Received(query, "udp", addr)))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _reply(self, rx: Received) -> None:
        for data in await self.owner.reply_to(rx):
            if self.transport is not None and not self.transport.is_closing():
                with contextlib.suppress(OSError):
                    self.transport.sendto(data, rx.addr)


async def eventually(predicate: Callable[[], bool], time_limit: float = 5.0) -> None:
    """Poll ``predicate`` until it holds, failing after ``time_limit``."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + time_limit
    while not predicate():
        if loop.time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.005)
