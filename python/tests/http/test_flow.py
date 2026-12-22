# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import asyncio

import pytest

from shardnet.http.errors import BodyTooLargeError
from shardnet.http.flow import ByteStream, WriteFlow
from shardnet.http.headers import Headers


async def test_read_returns_chunks_then_eof() -> None:
    stream = ByteStream()
    stream.feed(b"ab")
    stream.feed(b"")
    stream.feed(b"cd")
    stream.feed_eof(Headers([("X", "1")]))
    assert await stream.read() == b"ab"
    assert await stream.read(1) == b"c"
    assert await stream.read(5) == b"d"
    assert stream.at_eof
    assert await stream.read() == b""
    assert stream.trailers["x"] == "1"
    with pytest.raises(RuntimeError):
        stream.feed(b"late")


async def test_reader_waits_for_data() -> None:
    stream = ByteStream()
    task = asyncio.create_task(stream.read())
    await asyncio.sleep(0)
    assert not task.done()
    stream.feed(b"x")
    assert await task == b"x"


async def test_backpressure_pauses_and_resumes() -> None:
    calls: list[str] = []
    stream = ByteStream(
        high_water=8,
        pause=lambda: calls.append("pause"),
        resume=lambda: calls.append("resume"),
    )
    stream.feed(b"12345")
    stream.feed(b"67890")
    stream.feed(b"x")
    assert calls == ["pause"]
    assert stream.buffered == 11
    await stream.read()
    assert calls == ["pause"]
    await stream.read()
    assert calls == ["pause", "resume"]


async def test_reading_everything_always_resumes() -> None:
    calls: list[str] = []
    stream = ByteStream(
        high_water=4,
        pause=lambda: calls.append("pause"),
        resume=lambda: calls.append("resume"),
    )
    stream.feed(b"123456")
    assert await stream.read(1) == b"1"
    assert calls == ["pause"]
    task = asyncio.create_task(stream.read_all())
    await asyncio.sleep(0)
    assert calls == ["pause", "resume"]
    stream.feed_eof()
    assert await task == b"23456"


async def test_first_wait_hook_runs_once() -> None:
    hooks: list[int] = []
    stream = ByteStream(on_first_wait=lambda: hooks.append(1))
    stream.feed(b"x")
    assert await stream.read() == b"x"
    assert hooks == []
    task = asyncio.create_task(stream.read())
    await asyncio.sleep(0)
    stream.feed(b"y")
    await task
    task = asyncio.create_task(stream.read())
    await asyncio.sleep(0)
    stream.feed_eof()
    await task
    assert hooks == [1]


async def test_exception_reaches_reader() -> None:
    stream = ByteStream()
    stream.feed(b"ok")
    stream.set_exception(ValueError("bad"))
    assert await stream.read() == b"ok"
    with pytest.raises(ValueError, match="bad"):
        await stream.read()
    assert stream.finished


async def test_exception_after_eof_is_ignored() -> None:
    stream = ByteStream()
    stream.feed_eof()
    stream.set_exception(ValueError("late"))
    assert await stream.read() == b""


async def test_read_all_limit_and_iteration() -> None:
    stream = ByteStream()
    for piece in (b"aa", b"bb", b"cc"):
        stream.feed(piece)
    stream.feed_eof()
    assert [chunk async for chunk in stream] == [b"aa", b"bb", b"cc"]
    stream = ByteStream()
    stream.feed(b"x" * 10)
    stream.feed_eof()
    with pytest.raises(BodyTooLargeError):
        await stream.read_all(limit=9)


async def test_write_flow_drain() -> None:
    flow = WriteFlow()
    await flow.drain()
    flow.pause_writing()
    task = asyncio.create_task(flow.drain())
    await asyncio.sleep(0)
    assert not task.done()
    flow.resume_writing()
    await task


async def test_write_flow_connection_lost_fails_waiters() -> None:
    flow = WriteFlow()
    flow.pause_writing()
    task = asyncio.create_task(flow.drain())
    await asyncio.sleep(0)
    flow.connection_lost(None)
    with pytest.raises(ConnectionResetError):
        await task
    with pytest.raises(ConnectionResetError):
        await flow.drain()
    assert flow.closed
