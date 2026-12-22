# SPDX-License-Identifier: Apache-2.0
"""Socket helpers: address parsing and SO_REUSEPORT listeners.

shardnet services scale like the C engine: every worker process opens its
own listening socket on the same port with ``SO_REUSEPORT``, and the
kernel spreads connections across them. :func:`bind_tcp` and
:func:`bind_udp` create those sockets so asyncio can adopt them with
``loop.create_server(sock=...)`` / ``create_datagram_endpoint(sock=...)``.
"""

from __future__ import annotations

import ipaddress
import socket
from typing import NamedTuple

__all__ = [
    "Address",
    "bind_tcp",
    "bind_udp",
    "format_address",
    "free_port",
    "parse_address",
    "sockaddr_family",
]


class Address(NamedTuple):
    host: str
    port: int

    def __str__(self) -> str:
        return format_address(self.host, self.port)


def parse_address(text: str, default_port: int | None = None) -> Address:
    """Parse ``host:port``, ``[v6]:port``, ``:port``, or a bare host.

    A bare host needs ``default_port``. An empty host (``":7000"``) means all
    IPv4 interfaces.
    """
    text = text.strip()
    if not text:
        raise ValueError("empty address")
    host: str
    port_text: str | None
    if text.startswith("["):
        end = text.find("]")
        if end < 0:
            raise ValueError(f"unterminated IPv6 literal in {text!r}")
        host = text[1:end]
        rest = text[end + 1 :]
        if rest and not rest.startswith(":"):
            raise ValueError(f"junk after IPv6 literal in {text!r}")
        port_text = rest[1:] if rest else None
    elif text.count(":") == 1:
        host, port_text = text.split(":")
    elif text.count(":") > 1:
        host, port_text = text, None  # bare IPv6 literal
    else:
        host, port_text = text, None
    if port_text is None or port_text == "":
        if default_port is None:
            raise ValueError(f"missing port in {text!r}")
        port = default_port
    else:
        if not port_text.isdigit():
            raise ValueError(f"invalid port in {text!r}")
        port = int(port_text)
    if not 0 <= port <= 65535:
        raise ValueError(f"port out of range in {text!r}")
    return Address(host or "0.0.0.0", port)


def format_address(host: str, port: int) -> str:
    """Inverse of :func:`parse_address`; brackets IPv6 literals."""
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


def sockaddr_family(host: str) -> socket.AddressFamily:
    """AF_INET6 for an IPv6 literal, else AF_INET."""
    try:
        ip = ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return socket.AF_INET
    return socket.AF_INET6 if ip.version == 6 else socket.AF_INET


def _reusable_socket(
    host: str, kind: socket.SocketKind, proto: int, reuse_port: bool
) -> socket.socket:
    sock = socket.socket(sockaddr_family(host), kind, proto)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if reuse_port:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
    except BaseException:
        sock.close()
        raise
    return sock


def bind_tcp(
    host: str, port: int, *, backlog: int = 1024, reuse_port: bool = True
) -> socket.socket:
    """Non-blocking listening TCP socket. Port 0 picks a free port.

    The socket is created with ``IPPROTO_TCP`` rather than protocol 0.
    Accepted sockets inherit that, and asyncio only enables TCP_NODELAY on
    sockets that say they are TCP. Without it, small keep-alive responses
    wait out Nagle's algorithm and the peer's delayed ACK, about 40 ms
    each.

    When handing the socket to ``loop.create_server(sock=...)`` or
    ``asyncio.start_server(sock=...)``, pass ``backlog=`` too: asyncio
    calls ``listen()`` again with its own default of 100, which would
    silently replace the backlog set here.
    """
    sock = _reusable_socket(host, socket.SOCK_STREAM, socket.IPPROTO_TCP, reuse_port)
    try:
        sock.bind((host, port))
        sock.listen(backlog)
        sock.setblocking(False)
    except BaseException:
        sock.close()
        raise
    return sock


def bind_udp(host: str, port: int, *, reuse_port: bool = True) -> socket.socket:
    """Non-blocking bound UDP socket. Port 0 picks a free port."""
    sock = _reusable_socket(host, socket.SOCK_DGRAM, socket.IPPROTO_UDP, reuse_port)
    try:
        sock.bind((host, port))
        sock.setblocking(False)
    except BaseException:
        sock.close()
        raise
    return sock


def free_port(
    host: str = "127.0.0.1", kind: socket.SocketKind = socket.SOCK_STREAM
) -> int:
    """A port that was free a moment ago. Racy by nature: for tests only."""
    with socket.socket(sockaddr_family(host), kind) as s:
        s.bind((host, 0))
        port: int = s.getsockname()[1]
        return port
