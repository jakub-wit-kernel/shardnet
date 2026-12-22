# SPDX-License-Identifier: Apache-2.0
"""Sending one query to one server over UDP or TCP.

Shared by the forwarder and the stub resolver. Responses arriving over
UDP are only accepted if they come from the address the query went to,
carry the query's ID, have QR set and repeat the question; anything
else is ignored and the wait continues (RFC 5452). Together with a
random query ID and the kernel's random ephemeral source port that
makes blind spoofing a 32-bit guess per packet. The socket is
deliberately left unconnected so the source check is ours, not the
kernel's, and visible to tests.

Over TCP a response that does not match is an error rather than
something to skip, since nobody but the server can inject into the
stream.
"""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import secrets
import socket
from typing import NamedTuple

from shardnet.common.clock import Deadline

from .constants import Flag
from .errors import DnsError, WireError
from .message import Message

__all__ = [
    "QueryError",
    "QueryTimeoutError",
    "Server",
    "exchange",
    "new_query_id",
    "tcp_exchange",
    "udp_exchange",
]


class QueryError(DnsError):
    """A query could not be completed (network error, bad response)."""


class QueryTimeoutError(QueryError):
    """No acceptable response arrived in time."""


class Server(NamedTuple):
    """A server address. ``host`` must be an IP literal."""

    host: str
    port: int = 53

    @property
    def family(self) -> socket.AddressFamily:
        ip = ipaddress.ip_address(self.host)
        return socket.AF_INET6 if ip.version == 6 else socket.AF_INET

    def matches(self, addr: tuple[str | int, ...]) -> bool:
        """True if the datagram source ``addr`` is this server."""
        try:
            host = ipaddress.ip_address(str(addr[0]).split("%", 1)[0])
        except ValueError:
            return False
        return host == ipaddress.ip_address(self.host) and addr[1] == self.port

    def __str__(self) -> str:
        return (
            f"[{self.host}]:{self.port}"
            if ":" in self.host
            else f"{self.host}:{self.port}"
        )


def new_query_id() -> int:
    """A query ID from the OS CSPRNG, so off-path attackers cannot guess it."""
    return secrets.randbelow(0x10000)


def _acceptable(query: Message, response: Message, exact_case: bool) -> bool:
    if response.id != query.id or Flag.QR not in response.flags:
        return False
    if len(response.questions) != len(query.questions):
        return False
    for asked, echoed in zip(query.questions, response.questions, strict=True):
        if not asked.matches(echoed):
            return False
        if exact_case and asked.name.labels != echoed.name.labels:
            return False
    return True


class _UdpExchange(asyncio.DatagramProtocol):
    def __init__(self, query: Message, server: Server, exact_case: bool) -> None:
        self.query = query
        self.server = server
        self.exact_case = exact_case
        self.future: asyncio.Future[Message] = (
            asyncio.get_running_loop().create_future()
        )
        self.ignored = 0

    def datagram_received(self, data: bytes, addr: tuple[str | int, ...]) -> None:
        if self.future.done() or not self.server.matches(addr):
            self.ignored += 1
            return
        try:
            response = Message.from_wire(data)
        except WireError:
            self.ignored += 1
            return
        if not _acceptable(self.query, response, self.exact_case):
            self.ignored += 1
            return
        self.future.set_result(response)

    def error_received(self, exc: Exception) -> None:
        # ICMP port unreachable and friends: the server is not there.
        if not self.future.done():
            self.future.set_exception(QueryError(f"{self.server}: {exc}"))


async def udp_exchange(
    query: Message, server: Server, time_limit: float, *, exact_case: bool = False
) -> Message:
    """Send ``query`` over UDP and wait for an acceptable response.

    With ``exact_case`` the echoed question must match letter case too,
    which is what makes 0x20 case randomization a defence.
    """
    loop = asyncio.get_running_loop()
    family = server.family
    local = ("::" if family == socket.AF_INET6 else "0.0.0.0", 0)
    try:
        transport, protocol = await loop.create_datagram_endpoint(
            lambda: _UdpExchange(query, server, exact_case),
            local_addr=local,
            family=family,
        )
    except OSError as e:
        raise QueryError(f"{server}: {e.strerror}") from None
    try:
        transport.sendto(query.to_wire(), (server.host, server.port))
        async with asyncio.timeout(time_limit):
            return await protocol.future
    except TimeoutError:
        raise QueryTimeoutError(
            f"{server}: no response within {time_limit:g}s"
        ) from None
    finally:
        transport.close()


async def tcp_exchange(
    query: Message, server: Server, time_limit: float, *, exact_case: bool = False
) -> Message:
    """Send ``query`` over TCP (RFC 7766 length-prefixed framing)."""
    data = query.to_wire()
    writer: asyncio.StreamWriter | None = None
    try:
        async with asyncio.timeout(time_limit):
            reader, writer = await asyncio.open_connection(server.host, server.port)
            writer.write(len(data).to_bytes(2, "big") + data)
            await writer.drain()
            length = int.from_bytes(await reader.readexactly(2), "big")
            response = Message.from_wire(await reader.readexactly(length))
    except TimeoutError:
        raise QueryTimeoutError(
            f"{server}: no TCP response within {time_limit:g}s"
        ) from None
    except asyncio.IncompleteReadError:
        raise QueryError(f"{server}: connection closed mid-response") from None
    except WireError as e:
        raise QueryError(f"{server}: malformed response: {e}") from None
    except OSError as e:
        raise QueryError(f"{server}: {e.strerror or e}") from None
    finally:
        if writer is not None:
            writer.close()
            with contextlib.suppress(OSError):
                await writer.wait_closed()
    if not _acceptable(query, response, exact_case):
        raise QueryError(f"{server}: response does not match the query")
    return response


async def exchange(
    query: Message,
    server: Server,
    time_limit: float,
    *,
    tcp: bool = False,
    exact_case: bool = False,
) -> Message:
    """Query over UDP, retrying over TCP if the answer was truncated.

    ``time_limit`` bounds the whole exchange, fallback included.
    """
    if tcp:
        return await tcp_exchange(query, server, time_limit, exact_case=exact_case)
    deadline = Deadline(time_limit)
    response = await udp_exchange(query, server, time_limit, exact_case=exact_case)
    if Flag.TC not in response.flags:
        return response
    remaining = deadline.remaining()
    if not remaining:
        raise QueryTimeoutError(f"{server}: no time left for the TCP retry")
    return await tcp_exchange(query, server, remaining, exact_case=exact_case)
