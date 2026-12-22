# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio
import socket

import pytest

from shardnet.common.netutil import (
    Address,
    bind_tcp,
    bind_udp,
    format_address,
    free_port,
    parse_address,
    sockaddr_family,
)


@pytest.mark.parametrize(
    ("text", "default", "want"),
    [
        ("127.0.0.1:80", None, Address("127.0.0.1", 80)),
        ("localhost:8080", None, Address("localhost", 8080)),
        (":7000", None, Address("0.0.0.0", 7000)),
        ("[::1]:53", None, Address("::1", 53)),
        ("[::1]", 53, Address("::1", 53)),
        ("::1", 53, Address("::1", 53)),
        ("example.com", 443, Address("example.com", 443)),
        ("host:", 9, Address("host", 9)),
        ("  10.0.0.1:0 ", None, Address("10.0.0.1", 0)),
    ],
)
def test_parse_address(text: str, default: int | None, want: Address) -> None:
    assert parse_address(text, default) == want


@pytest.mark.parametrize(
    "bad", ["", "host", "host:http", "host:70000", "[::1", "[::1]x", "[::1]:"]
)
def test_parse_address_rejects(bad: str) -> None:
    with pytest.raises(ValueError):  # noqa: PT011 - several messages
        parse_address(bad)


def test_format_address_round_trips() -> None:
    for addr in (Address("127.0.0.1", 1), Address("::1", 2), Address("h", 3)):
        assert parse_address(str(addr)) == addr
    assert format_address("::1", 5) == "[::1]:5"


def test_sockaddr_family() -> None:
    assert sockaddr_family("::1") == socket.AF_INET6
    assert sockaddr_family("fe80::1%eth0") == socket.AF_INET6
    assert sockaddr_family("10.1.2.3") == socket.AF_INET
    assert sockaddr_family("localhost") == socket.AF_INET


def test_reuse_port_lets_two_listeners_share_a_port() -> None:
    a = bind_tcp("127.0.0.1", 0)
    try:
        port = a.getsockname()[1]
        b = bind_tcp("127.0.0.1", port)
        b.close()
    finally:
        a.close()


def test_without_reuse_port_second_bind_fails() -> None:
    a = bind_tcp("127.0.0.1", 0, reuse_port=False)
    try:
        with pytest.raises(OSError, match="in use"):
            bind_tcp("127.0.0.1", a.getsockname()[1], reuse_port=False)
    finally:
        a.close()


async def test_bound_sockets_work_with_asyncio() -> None:
    sock = bind_tcp("127.0.0.1", 0)
    port = sock.getsockname()[1]

    async def handle(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        w.write(await r.read(5))
        await w.drain()
        w.close()

    server = await asyncio.start_server(handle, sock=sock)
    async with server:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"hello")
        assert await reader.read(5) == b"hello"
        writer.close()
        await writer.wait_closed()


async def test_bind_udp_receives() -> None:
    sock = bind_udp("127.0.0.1", 0)
    port = sock.getsockname()[1]
    loop = asyncio.get_running_loop()
    got: asyncio.Future[bytes] = loop.create_future()

    class P(asyncio.DatagramProtocol):
        def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
            got.set_result(data)

    transport, _ = await loop.create_datagram_endpoint(P, sock=sock)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as c:
            c.sendto(b"ping", ("127.0.0.1", port))
        assert await asyncio.wait_for(got, 2) == b"ping"
    finally:
        transport.close()


def test_bind_errors_close_the_socket() -> None:
    with pytest.raises(OSError):  # noqa: PT011 - platform message
        bind_tcp("203.0.113.1", 0)  # TEST-NET-3: not a local address
    with pytest.raises(OSError):  # noqa: PT011 - platform message
        bind_udp("203.0.113.1", 0)


def test_free_port() -> None:
    port = free_port()
    assert 0 < port < 65536
    assert 0 < free_port(kind=socket.SOCK_DGRAM) < 65536


async def test_accepted_connections_get_tcp_nodelay() -> None:
    # asyncio only sets TCP_NODELAY on sockets whose proto is IPPROTO_TCP,
    # and accepted sockets inherit it from the listener.
    sock = bind_tcp("127.0.0.1", 0)
    port = sock.getsockname()[1]
    assert sock.proto == socket.IPPROTO_TCP
    seen: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    async def handle(r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        raw = w.get_extra_info("socket")
        seen.set_result(raw.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY))
        w.close()

    server = await asyncio.start_server(handle, sock=sock)
    async with server:
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        assert await asyncio.wait_for(seen, 2) == 1
        writer.close()
        await writer.wait_closed()
