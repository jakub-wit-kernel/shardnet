# SPDX-License-Identifier: Apache-2.0
"""WebSocket over the HTTP server, driven by a raw socket client."""

from __future__ import annotations

import asyncio
import struct
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest

from shardnet.http.errors import HttpError
from shardnet.http.headers import Headers
from shardnet.http.httpd import HttpServer
from shardnet.http.message import Request, Response
from shardnet.http.parser import RequestHead
from shardnet.http.router import Router
from shardnet.http.websocket import (
    ConnectionClosedError,
    WebSocket,
    upgrade,
    websocket_route,
)
from shardnet.http.ws_frames import Frame, FrameDecoder, Opcode, encode_frame
from shardnet.http.ws_handshake import accept_key

from .helpers import TIMEOUT, RawClient, running_server

KEY = "dGhlIHNhbXBsZSBub25jZQ=="
UPGRADE = (
    b"GET /ws HTTP/1.1\r\nHost: t\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
    b"Sec-WebSocket-Key: " + KEY.encode() + b"\r\nSec-WebSocket-Version: 13\r\n"
)

WsHandler = Callable[[WebSocket, Request], Awaitable[None]]


class RawWs:
    """The client half of a WebSocket, frame by frame."""

    def __init__(self, client: RawClient, leftover: bytes) -> None:
        self.client = client
        self.decoder = FrameDecoder(expect_masked=False)
        self.frames: list[Frame] = self.decoder.feed(leftover)

    async def send(
        self, opcode: Opcode, payload: bytes = b"", *, fin: bool = True
    ) -> None:
        await self.client.send(encode_frame(opcode, payload, fin=fin, mask=True))

    async def frame(self) -> Frame:
        while not self.frames:
            data = await asyncio.wait_for(self.client.reader.read(65536), TIMEOUT)
            if not data:
                raise EOFError("server closed the connection")
            self.frames.extend(self.decoder.feed(data))
        return self.frames.pop(0)

    async def close_frame(self) -> tuple[int, bytes]:
        while True:
            frame = await self.frame()
            if frame.opcode is Opcode.CLOSE:
                return struct.unpack("!H", frame.payload[:2])[0], frame.payload[2:]


async def echo(ws: WebSocket, request: Request) -> None:
    async for message in ws:
        await ws.send(message)


def app_for(handler: WsHandler, **options: Any) -> Router:
    router = Router()
    router.add("GET", "/ws", websocket_route(**options)(handler))
    return router


@pytest.fixture
def handler() -> WsHandler:
    return echo


async def connect(port: int, extra: bytes = b"") -> RawWs:
    client = await RawClient.connect(port)
    r = await client.request(UPGRADE + extra + b"\r\n")
    assert r.status == 101, r.body
    assert r.header("sec-websocket-accept") == accept_key(KEY)
    return RawWs(client, client.parser.take_buffered())


async def session(
    handler: WsHandler, **options: Any
) -> AsyncIterator[tuple[HttpServer, RawWs]]:
    async with running_server(app_for(handler, **options)) as server:
        ws = await connect(server.port)
        try:
            yield server, ws
        finally:
            await ws.client.close()


async def test_echo_text_and_binary() -> None:
    async for _server, ws in session(echo):
        await ws.send(Opcode.TEXT, "héllo".encode())
        assert await ws.frame() == Frame(Opcode.TEXT, "héllo".encode())
        await ws.send(Opcode.BINARY, b"\x00\xff")
        assert await ws.frame() == Frame(Opcode.BINARY, b"\x00\xff")


async def test_fragmented_message_is_reassembled() -> None:
    async for _server, ws in session(echo):
        await ws.send(Opcode.TEXT, b"frag", fin=False)
        await ws.send(Opcode.PING, b"mid")
        await ws.send(Opcode.CONTINUATION, b"mented")
        assert await ws.frame() == Frame(Opcode.PONG, b"mid")
        assert await ws.frame() == Frame(Opcode.TEXT, b"fragmented")


async def test_client_close_is_echoed_and_tcp_closed() -> None:
    async for _server, ws in session(echo):
        await ws.send(Opcode.CLOSE, struct.pack("!H", 1000) + b"bye")
        assert await ws.close_frame() == (1000, b"")
        assert await ws.client.read_eof() == b""


@pytest.mark.parametrize(
    ("frames", "code"),
    [
        ([(Opcode.TEXT, b"\xff\xfe")], 1007),
        ([(Opcode.BINARY, b"x" * 2000)], 1009),
        ([(Opcode.CONTINUATION, b"x")], 1002),
        ([(Opcode.CLOSE, struct.pack("!H", 1005))], 1002),
    ],
)
async def test_protocol_errors_close_with_code(
    frames: list[tuple[Opcode, bytes]], code: int
) -> None:
    async for _server, ws in session(echo, max_message=1024):
        for opcode, payload in frames:
            await ws.send(opcode, payload)
        assert (await ws.close_frame())[0] == code
        assert await ws.client.read_eof() == b""


async def test_unmasked_client_frame_is_1002() -> None:
    async for _server, ws in session(echo):
        await ws.client.send(encode_frame(Opcode.TEXT, b"naked"))
        assert (await ws.close_frame())[0] == 1002


async def test_server_initiated_close() -> None:
    async def bye(ws: WebSocket, request: Request) -> None:
        await ws.send("goodbye")
        await ws.close(4000, "done here")
        assert ws.close_code == 4000

    async for _server, ws in session(bye):
        assert await ws.frame() == Frame(Opcode.TEXT, b"goodbye")
        assert await ws.close_frame() == (4000, b"done here")
        await ws.send(Opcode.CLOSE, struct.pack("!H", 4000))
        assert await ws.client.read_eof() == b""


async def test_handler_crash_closes_with_1011() -> None:
    async def crash(ws: WebSocket, request: Request) -> None:
        await ws.recv()
        raise RuntimeError("bug")

    async for _server, ws in session(crash):
        await ws.send(Opcode.TEXT, b"trigger")
        assert (await ws.close_frame())[0] == 1011


async def test_close_handshake_times_out() -> None:
    closed = asyncio.Event()

    async def impatient(ws: WebSocket, request: Request) -> None:
        ws.close_timeout = 0.2
        await ws.close(1000)
        closed.set()

    async for _server, ws in session(impatient):
        assert (await ws.close_frame())[0] == 1000
        # Never answer: the server gives up and drops the connection.
        await asyncio.wait_for(closed.wait(), TIMEOUT)
        assert await ws.client.read_eof() == b""


async def test_recv_after_peer_vanishes_raises() -> None:
    result: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    async def waiter(ws: WebSocket, request: Request) -> None:
        try:
            await ws.recv()
        except ConnectionClosedError as e:
            result.set_result(e.code)
            raise

    async for _server, ws in session(waiter):
        await ws.client.close()
        assert await asyncio.wait_for(result, TIMEOUT) == 1006


async def test_drain_closes_websockets_with_1001() -> None:
    async with running_server(app_for(echo)) as server:
        ws = await connect(server.port)
        try:
            stopping = asyncio.create_task(server.stop(drain=5.0))
            assert (await ws.close_frame())[0] == 1001
            await ws.send(Opcode.CLOSE, struct.pack("!H", 1001))
            await stopping
            assert await ws.client.read_eof() == b""
        finally:
            await ws.client.close()


async def test_subprotocol_negotiated() -> None:
    async with running_server(app_for(echo, subprotocols=["v2", "v1"])) as server:
        client = await RawClient.connect(server.port)
        try:
            r = await client.request(
                UPGRADE + b"Sec-WebSocket-Protocol: v1, v3\r\n\r\n"
            )
            assert r.header("sec-websocket-protocol") == "v1"
        finally:
            await client.close()


@pytest.mark.parametrize(
    ("request_bytes", "status"),
    [
        (UPGRADE.replace(b"Version: 13", b"Version: 8") + b"\r\n", 426),
        (UPGRADE.replace(KEY.encode(), b"short") + b"\r\n", 400),
        (UPGRADE + b"Content-Length: 2\r\n\r\nhi", 400),
    ],
)
async def test_bad_handshakes_get_http_errors(
    request_bytes: bytes, status: int
) -> None:
    async with running_server(app_for(echo)) as server:
        client = await RawClient.connect(server.port)
        try:
            assert (await client.request(request_bytes)).status == status
        finally:
            await client.close()


async def test_upgrade_without_server_support_is_400() -> None:
    request = Request(RequestHead("GET", "/", (1, 1), Headers()))
    with pytest.raises(HttpError):
        await upgrade(request)


async def test_frames_pipelined_with_the_handshake() -> None:
    async with running_server(app_for(echo)) as server:
        client = await RawClient.connect(server.port)
        try:
            frame = encode_frame(Opcode.TEXT, b"early", mask=True)
            r = await client.request(UPGRADE + b"\r\n" + frame)
            assert r.status == 101
            ws = RawWs(client, client.parser.take_buffered())
            assert await ws.frame() == Frame(Opcode.TEXT, b"early")
        finally:
            await client.close()


async def test_plain_handler_can_upgrade() -> None:
    async def handler(request: Request) -> Response:
        ws = await upgrade(request)
        await ws.send(await ws.recv())
        await ws.close()
        return Response(b"", status=101)

    async with running_server(handler) as server:
        ws = await connect(server.port)
        try:
            await ws.send(Opcode.TEXT, b"ping")
            assert await ws.frame() == Frame(Opcode.TEXT, b"ping")
        finally:
            await ws.client.close()
