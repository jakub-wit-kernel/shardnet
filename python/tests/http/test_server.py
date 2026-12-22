# SPDX-License-Identifier: Apache-2.0
"""End-to-end server behaviour over real sockets."""

from __future__ import annotations

import asyncio
import socket
import struct
from collections.abc import AsyncIterator

from shardnet.http.errors import HttpError
from shardnet.http.httpd import ServerConfig
from shardnet.http.message import Request, Response

from .helpers import get, open_client, running_server, serve, wait_for


async def test_get_and_keep_alive() -> None:
    async with running_server() as server, open_client(server.port) as client:
        for path in ("/a", "/b"):
            r = await client.request(get(path))
            assert r.status == 200
            assert r.body == f"GET {path} 0\n".encode()
            assert r.header("content-length") == str(len(r.body))
            assert r.header("server") == "shardnet"
            assert r.header(
                "date",
            ).endswith("GMT")  # type: ignore[union-attr]
            assert r.head.keep_alive
        assert len(server.connections) == 1


async def test_post_body_is_echoed() -> None:
    async with running_server() as server, open_client(server.port) as client:
        r = await client.request(
            b"POST /p HTTP/1.1\r\nHost: t\r\nContent-Length: 5\r\n\r\nhello"
        )
        assert r.body == b"POST /p 5\nhello"
        r = await client.request(
            b"POST /c HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n"
        )
        assert r.body == b"POST /c 5\nabcde"


async def test_pipelined_requests_answered_in_order() -> None:
    async with running_server() as server, open_client(server.port) as client:
        await client.send(get("/1") + get("/2") + get("/3"))
        bodies = [(await client.response()).body for _ in range(3)]
        assert bodies == [b"GET /1 0\n", b"GET /2 0\n", b"GET /3 0\n"]


async def test_connection_close_is_honoured() -> None:
    async with running_server() as server, open_client(server.port) as client:
        r = await client.request(get("/", b"Connection: close\r\n"))
        assert r.header("connection") == "close"
        assert await client.read_eof() == b""


async def test_http10_closes_by_default_and_keeps_alive_on_request() -> None:
    async with running_server() as server, open_client(server.port) as client:
        r = await client.request(b"GET /x HTTP/1.0\r\nConnection: keep-alive\r\n\r\n")
        assert r.header("connection") == "keep-alive"
        r = await client.request(b"GET /y HTTP/1.0\r\n\r\n")
        assert r.header("connection") == "close"
        assert await client.read_eof() == b""


async def test_head_response_has_headers_but_no_body() -> None:
    async with running_server() as server, open_client(server.port) as client:
        r = await client.request(b"HEAD /h HTTP/1.1\r\nHost: t\r\n\r\n", "HEAD")
        assert r.header("content-length") == str(len(b"HEAD /h 0\n"))
        assert r.body == b""
        r = await client.request(get("/after"))
        assert r.body == b"GET /after 0\n"


async def test_bodyless_statuses_drop_length() -> None:
    async def handler(request: Request) -> Response:
        return Response(b"ignored", status=int(request.path[1:]))

    async with serve(handler) as (_server, client):
        for status in (204, 304):
            r = await client.request(get(f"/{status}"))
            assert r.status == status
            assert r.header("content-length") is None


async def test_streamed_response_is_chunked() -> None:
    async def handler(request: Request) -> Response:
        async def gen() -> AsyncIterator[bytes]:
            for i in range(3):
                yield f"part{i};".encode()
                await asyncio.sleep(0)

        return Response.streaming(gen(), content_type="text/plain")

    async with serve(handler) as (_server, client):
        r = await client.request(get())
        assert r.head.chunked
        assert r.body == b"part0;part1;part2;"
        r = await client.request(b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n")
        assert r.body == b"part0;part1;part2;"
        assert r.header("connection") == "close"
        assert r.header("transfer-encoding") is None


async def test_streamed_response_with_declared_length() -> None:
    async def handler(request: Request) -> Response:
        async def gen() -> AsyncIterator[bytes]:
            yield b"abc"
            yield b"de"

        response = Response.streaming(gen())
        response.headers["Content-Length"] = request.path[1:]
        return response

    async with serve(handler) as (_server, client):
        r = await client.request(get("/5"))
        assert r.body == b"abcde"
        assert not r.head.chunked
        # A stream that disagrees with its declared length aborts the
        # connection rather than send a well-formed wrong message.
        await client.send(get("/9"))
        data = await client.read_eof()
        assert data.startswith(b"HTTP/1.1 200 OK")
        assert data.endswith(b"abcde")


async def test_handler_errors_become_responses() -> None:
    async def handler(request: Request) -> Response:
        if request.path == "/teapot":
            raise HttpError(418, "short and stout", headers=[("X-Pot", "1")])
        raise RuntimeError("boom")

    async with serve(handler) as (_server, client):
        r = await client.request(get("/teapot"))
        assert (r.status, r.header("x-pot")) == (418, "1")
        assert r.body == b"418 short and stout\n"
        r = await client.request(get("/crash"))
        assert r.status == 500
        assert r.head.keep_alive


async def test_malformed_request_gets_status_and_close() -> None:
    te = b"Transfer-Encoding: gzip, chunked\r\n"
    async with running_server() as server:
        for raw, status in [
            (b"GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n", 400),
            (b"GET / HTTP/2.0\r\n\r\n", 505),
            (b"GET /" + b"a" * 9000 + b" HTTP/1.1\r\n\r\n", 414),
            (b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 9999999\r\n\r\n", 413),
            (b"POST / HTTP/1.1\r\nHost: a\r\n" + te + b"\r\n", 501),
        ]:
            async with open_client(server.port) as client:
                r = await client.request(raw)
                assert r.status == status, raw[:40]
                assert r.header("connection") == "close"
                assert await client.read_eof() == b""


async def test_bad_chunk_while_handler_reads_closes() -> None:
    async with running_server() as server, open_client(server.port) as client:
        r = await client.request(
            b"POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n"
        )
        assert r.status == 400
        assert r.header("connection") == "close"
        assert await client.read_eof() == b""


async def test_unread_body_is_skipped_for_keep_alive() -> None:
    async def handler(request: Request) -> Response:
        return Response(b"ignored the body")

    async with serve(handler) as (_server, client):
        r = await client.request(
            b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nabc" + get()
        )
        assert r.head.keep_alive
        r = await client.response()
        assert r.body == b"ignored the body"


async def test_client_reset_cancels_handler() -> None:
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def handler(request: Request) -> Response:
        started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        return Response(b"")

    async with serve(handler) as (server, client):
        await client.send(get())
        await started.wait()
        sock = client.writer.get_extra_info("socket")
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        await client.close()  # SO_LINGER 0 turns the close into a reset
        await asyncio.wait_for(cancelled.wait(), 5)
        await wait_for(lambda: not server.connections)


async def test_half_closed_client_still_gets_its_response() -> None:
    async with running_server() as server, open_client(server.port) as client:
        await client.send(b"GET /half HTTP/1.0\r\n\r\n")
        client.writer.write_eof()
        data = await client.read_eof()
        assert data.startswith(b"HTTP/1.1 200 OK\r\n")
        assert data.endswith(b"GET /half 0\n")


async def test_max_requests_per_connection() -> None:
    config = ServerConfig(max_requests=3)
    async with serve(config=config) as (_server, client):
        await client.send(get("/1") + get("/2") + get("/3") + get("/4"))
        responses = [await client.response() for _ in range(3)]
        assert [r.head.keep_alive for r in responses] == [True, True, False]
        assert responses[-1].header("connection") == "close"
        assert await client.read_eof() == b""


async def test_unlimited_requests() -> None:
    config = ServerConfig(max_requests=0)
    async with serve(config=config) as (_server, client):
        await client.send(get() * 50)
        for _ in range(50):
            assert (await client.response()).head.keep_alive


async def test_pipelined_flood_pauses_reading() -> None:
    release = asyncio.Event()
    served = 0

    async def handler(request: Request) -> Response:
        nonlocal served
        await release.wait()
        served += 1
        return Response(b"ok")

    config = ServerConfig(max_pipelined=4096, max_requests=0)
    async with (
        running_server(handler, config) as server,
        open_client(server.port) as client,
    ):
        count = 2000
        sender = asyncio.create_task(client.send(get() * count))
        await wait_for(lambda: any(c.reading_paused for c in server.connections))
        release.set()
        for _ in range(count):
            assert (await client.response()).body == b"ok"
        await sender
        assert served == count


async def test_expect_100_continue_when_handler_reads() -> None:
    async with serve() as (_server, client):
        await client.send(
            b"PUT /u HTTP/1.1\r\nHost: t\r\nExpect: 100-continue\r\n"
            b"Content-Length: 4\r\n\r\n"
        )
        line = await asyncio.wait_for(client.reader.readuntil(b"\r\n\r\n"), 5)
        assert line == b"HTTP/1.1 100 Continue\r\n\r\n"
        await client.send(b"data")
        r = await client.response()
        assert r.body == b"PUT /u 4\ndata"
        assert r.head.keep_alive


async def test_expect_100_continue_rejected_without_reading() -> None:
    async def handler(request: Request) -> Response:
        return Response(b"no", status=401)

    async with serve(handler) as (_server, client):
        r = await client.request(
            b"PUT / HTTP/1.1\r\nHost: t\r\nExpect: 100-continue\r\n"
            b"Content-Length: 4\r\n\r\n"
        )
        assert r.status == 401
        assert r.interim == []
        assert r.header("connection") == "close"


async def test_late_body_is_discarded_for_keep_alive() -> None:
    async def handler(request: Request) -> Response:
        return Response(b"early")

    async with serve(handler) as (_server, client):
        r = await client.request(
            b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 10\r\n\r\nabcde"
        )
        assert r.body == b"early"
        assert r.head.keep_alive
        r = await client.request(b"fghij" + get())
        assert r.body == b"early"


async def test_large_unread_body_closes() -> None:
    async def handler(request: Request) -> Response:
        return Response(b"early")

    config = ServerConfig(discard_limit=100)
    async with serve(handler, config) as (_server, client):
        await client.send(
            b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 1000\r\n\r\n" + b"x" * 1000
        )
        data = await client.read_eof()
        assert data.startswith(b"HTTP/1.1 200 OK")


async def test_keep_alive_round_trips_are_not_delayed_by_nagle() -> None:
    # With Nagle's algorithm on, every response written in two segments
    # waits for the client's delayed ACK (about 40 ms): 50 requests would
    # take two seconds.
    async def handler(request: Request) -> Response:
        async def gen() -> AsyncIterator[bytes]:
            yield b"x"

        return Response.streaming(gen())

    async with serve(handler) as (_server, client):
        loop = asyncio.get_running_loop()
        start = loop.time()
        for _ in range(50):
            assert (await client.request(get())).body == b"x"
        assert loop.time() - start < 1.0


async def test_body_arriving_with_its_head_does_not_stall() -> None:
    # More than max_pipelined bytes of body in the same segments as the
    # head used to pause reading as if they were pipelined requests; the
    # body stream, still under its own high-water mark, never resumed it.
    for size in (200 * 1024, 900 * 1024):  # under the 1 MiB default limit
        body = bytes(range(256)) * (size // 256)
        async with serve() as (_, client):
            head = f"POST /big HTTP/1.1\r\nHost: t\r\nContent-Length: {size}\r\n\r\n"
            r = await client.request(head.encode() + body)
            assert r.status == 200
            assert r.body == f"POST /big {size}\n".encode() + body
