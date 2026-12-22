# SPDX-License-Identifier: Apache-2.0
"""The supervisor's JSON-lines control channel."""

from __future__ import annotations

import asyncio
import socket
from collections.abc import AsyncIterator

import pytest

from shardnet.common.errors import ProtocolError
from shardnet.runtime.control import MAX_LINE, ControlChannel


@pytest.fixture
async def pair() -> AsyncIterator[tuple[ControlChannel, socket.socket]]:
    """A channel on one end, a raw socket on the other."""
    a, b = socket.socketpair()
    chan = await ControlChannel.open(a)
    b.setblocking(False)
    yield chan, b
    chan.close()
    await chan.wait_closed()
    b.close()


async def test_round_trip() -> None:
    a, b = socket.socketpair()
    left = await ControlChannel.open(a)
    right = await ControlChannel.open(b)
    try:
        await left.send({"op": "stats", "seq": 7})
        await left.send({"op": "stop", "drain": 1.5})
        assert await right.recv() == {"op": "stats", "seq": 7}
        assert await right.recv() == {"op": "stop", "drain": 1.5}
        right.send_nowait({"op": "ready", "pid": 42})
        assert await left.recv() == {"op": "ready", "pid": 42}
    finally:
        left.close()
        right.close()
        await left.wait_closed()
        await right.wait_closed()


async def test_eof_is_none(pair: tuple[ControlChannel, socket.socket]) -> None:
    chan, raw = pair
    raw.close()
    assert await chan.recv() is None


async def test_partial_line_at_eof_is_an_error(
    pair: tuple[ControlChannel, socket.socket],
) -> None:
    chan, raw = pair
    raw.sendall(b'{"op": "rea')
    raw.shutdown(socket.SHUT_WR)
    with pytest.raises(ProtocolError, match="mid-message"):
        await chan.recv()


@pytest.mark.parametrize(
    ("line", "match"),
    [
        (b"not json\n", "bad control message"),
        (b"\xff\xfe\n", "bad control message"),
        (b"[1, 2]\n", "object with an 'op'"),
        (b'{"seq": 1}\n', "object with an 'op'"),
        (b'{"op": 5}\n', "object with an 'op'"),
    ],
)
async def test_malformed_lines_raise(
    pair: tuple[ControlChannel, socket.socket], line: bytes, match: str
) -> None:
    chan, raw = pair
    raw.sendall(line)
    with pytest.raises(ProtocolError, match=match):
        await chan.recv()


async def test_oversized_line_raises(
    pair: tuple[ControlChannel, socket.socket],
) -> None:
    chan, raw = pair
    loop = asyncio.get_running_loop()
    sender = asyncio.create_task(loop.sock_sendall(raw, b"x" * (MAX_LINE + 10)))
    with pytest.raises(ProtocolError, match="longer than"):
        await chan.recv()
    sender.cancel()


async def test_send_requires_an_op(pair: tuple[ControlChannel, socket.socket]) -> None:
    chan, _ = pair
    with pytest.raises(ValueError, match="'op'"):
        await chan.send({"seq": 1})


async def test_send_refuses_oversized_messages(
    pair: tuple[ControlChannel, socket.socket],
) -> None:
    chan, _ = pair
    with pytest.raises(ValueError, match="too long"):
        await chan.send({"op": "x", "blob": "y" * MAX_LINE})
