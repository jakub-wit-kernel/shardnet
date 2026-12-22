# SPDX-License-Identifier: Apache-2.0
"""Every protocol driver against servers that misbehave."""

from __future__ import annotations

import dataclasses

import pytest

from shardnet.bench.engine import Engine
from shardnet.bench.workload import Workload

from . import servers

BASE = Workload(conns=1, depth=2, duration=0.15, warmup=0, timeout=0.05)


async def run(handler: servers.Handler, **changes: object) -> dict[str, int]:
    async with servers.Server(handler) as srv:
        w = dataclasses.replace(BASE, port=srv.port, **changes)  # type: ignore[arg-type]
        snap = await Engine(w).run()
    return {**snap.errors, "requests": snap.requests, **snap.codes}


@pytest.mark.parametrize(
    ("proto", "reply"),
    [
        ("tcp", b"x" * 64),
        ("http", b"HTTP/9 OK\r\n\r\n"),
        ("resp", b"?what\r\n"),
        ("line", b"z" * 70_000),
    ],
)
async def test_malformed_replies_are_protocol_errors(proto: str, reply: bytes) -> None:
    result = await run(servers.reply_with(reply), proto=proto, line="PING")
    assert result["protocol"] >= 1
    assert result["requests"] == 0


@pytest.mark.parametrize(
    ("proto", "handler"),
    [
        ("tcp", servers.echo_then_close(70)),
        ("http", servers.http_truncated),
        ("resp", servers.reply_and_close(b"+OK\r\n$10\r\nabc")),
        ("line", servers.reply_and_close(b"PONG\npartial line")),
    ],
)
async def test_server_closing_mid_reply_is_a_closed_error(
    proto: str, handler: servers.Handler
) -> None:
    result = await run(handler, proto=proto, line="PING")
    assert result["closed"] >= 1
    assert result["requests"] >= 1  # replies before the cut still count


@pytest.mark.parametrize("proto", ["tcp", "http", "resp", "line"])
async def test_silent_servers_time_out(proto: str) -> None:
    result = await run(servers.silent, proto=proto, line="PING")
    assert result["timeout"] >= 1
    assert result["requests"] == 0


async def test_resp_error_replies_are_counted_as_outcomes() -> None:
    result = await run(servers.resp_errors, proto="resp", resp_ops="set")
    assert result["requests"] > 0
    assert result["err"] == result["requests"]
    assert result["protocol"] == 0


async def test_line_error_replies_are_counted_as_outcomes() -> None:
    handler = servers.line_server(lambda line: b"ERR unknown")
    result = await run(handler, proto="line", line="GET x")
    assert result["err"] == result["requests"] > 0


async def test_http_server_closing_after_every_response() -> None:
    handler = servers.http_responder(close_every=1)
    async with servers.Server(handler) as srv:
        w = dataclasses.replace(BASE, port=srv.port, proto="http", depth=1)
        snap = await Engine(w).run()
    assert snap.error_total == 0
    assert snap.requests > 3
    assert snap.connects >= snap.requests  # one connection per response
