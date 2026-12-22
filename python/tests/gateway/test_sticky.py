# SPDX-License-Identifier: Apache-2.0
"""Consistent hashing end to end: sessions stick to one endpoint."""

from __future__ import annotations

import contextlib
from collections import Counter
from collections.abc import AsyncIterator

from shardnet.http.agent import HttpClient
from shardnet.http.httpd import HttpServer
from shardnet.http.message import Handler, Request, Response

from .helpers import RunningGateway, client, running_gateway, upstream_server

KEYS = [f"user-{i}" for i in range(40)]


def config(ports: list[int], hash_key: str) -> str:
    endpoints = ", ".join(f'{{ address = "127.0.0.1:{p}" }}' for p in ports)
    return (
        '[[listeners]]\naddress = "127.0.0.1:0"\n'
        f'[[upstreams]]\nname = "u"\nendpoints = [{endpoints}]\n'
        f'balancer = "consistent_hash"\nhash_key = "{hash_key}"\n'
        "virtual_nodes = 100\n"
        '[[routes]]\nname = "r"\nupstream = "u"\n'
    )


@contextlib.asynccontextmanager
async def three_upstreams() -> AsyncIterator[list[HttpServer]]:
    def named(name: str) -> Handler:
        async def handler(request: Request) -> Response:
            return Response(name.encode())

        return handler

    async with (
        upstream_server(named("a")) as a,
        upstream_server(named("b")) as b,
        upstream_server(named("c")) as c,
    ):
        yield [a, b, c]


async def owner(http: HttpClient, gw: RunningGateway, **kwargs: object) -> str:
    response = await http.get(gw.url("/"), **kwargs)
    return (await response.read()).decode()


async def test_header_key_sticks_and_spreads() -> None:
    async with (
        three_upstreams() as ups,
        running_gateway(config([u.port for u in ups], "header:X-User")) as gw,
        client() as http,
    ):
        owners = {}
        for key in KEYS:
            seen = {await owner(http, gw, headers={"X-User": key}) for _ in range(3)}
            assert len(seen) == 1, key
            owners[key] = seen.pop()
    spread = Counter(owners.values())
    assert set(spread) == {"a", "b", "c"}
    assert min(spread.values()) >= 5


async def test_cookie_key_and_remapping_when_an_endpoint_fails() -> None:
    async with (
        three_upstreams() as ups,
        running_gateway(config([u.port for u in ups], "cookie:session")) as gw,
        client() as http,
    ):

        async def owners() -> dict[str, str]:
            return {
                key: await owner(http, gw, headers={"Cookie": f"session={key}"})
                for key in KEYS
            }

        before = await owners()
        b = gw.state.upstreams["u"].endpoints[1]
        b.healthy = False
        after = await owners()
        b.healthy = True
        restored = await owners()
    # Only the sessions of the failed endpoint move; the rest stay put.
    for key in KEYS:
        if before[key] == "b":
            assert after[key] in {"a", "c"}
        else:
            assert after[key] == before[key]
    assert restored == before


async def test_requests_without_a_key_are_still_balanced() -> None:
    async with (
        three_upstreams() as ups,
        running_gateway(config([u.port for u in ups], "header:X-User")) as gw,
        client() as http,
    ):
        seen = Counter([await owner(http, gw) for _ in range(9)])
    assert seen == {"a": 3, "b": 3, "c": 3}
