# SPDX-License-Identifier: Apache-2.0
"""The public names of ``shardnet.runtime`` and its docstring example."""

from __future__ import annotations

import asyncio

import shardnet.runtime as rt
from shardnet.runtime import Connection, Handler, RuntimeConfig, Server

from .netutil import HOST, echo_once


def test_public_names_resolve() -> None:
    for name in rt.__all__:
        assert getattr(rt, name) is not None, name


async def test_the_docstring_example_works() -> None:
    class Upper(Handler):
        def on_data(self, conn: Connection, data: memoryview | bytes) -> int:
            conn.send(bytes(data).upper())
            return len(data)

    server = Server(Upper(), RuntimeConfig(host=HOST))
    await server.start()
    try:
        assert await asyncio.wait_for(echo_once(server.tcp_port, b"shout"), 5) == (
            b"SHOUT"
        )
    finally:
        await server.stop()
