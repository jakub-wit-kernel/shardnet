# SPDX-License-Identifier: Apache-2.0
"""The HTTP client against the package's own server."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator

import pytest

from shardnet.http.agent import ClientConfig, HttpClient, split_url
from shardnet.http.errors import HttpError
from shardnet.http.message import Request, Response
from shardnet.http.router import Router

from .helpers import running_server


def make_app() -> Router:
    router = Router()

    @router.route("/echo", ["GET", "POST", "PUT", "DELETE", "PATCH"])
    async def echo(request: Request) -> Response:
        body = await request.read()
        return Response.json(
            {
                "method": request.method,
                "target": request.target,
                "body": body.decode(),
                "headers": {k.lower(): v for k, v in request.headers.items()},
            }
        )

    @router.get("/status/{code:int}")
    async def status(request: Request) -> Response:
        return Response(b"s", status=request.path_params["code"])

    @router.get("/slow")
    async def slow(request: Request) -> Response:
        await asyncio.sleep(10)
        return Response(b"late")

    return router


@pytest.fixture
async def base() -> AsyncIterator[str]:
    async with running_server(make_app()) as server:
        yield f"http://127.0.0.1:{server.port}"


async def test_get_json(base: str) -> None:
    async with HttpClient() as client:
        response = await client.get(base + "/echo?x=1", params={"y": "2 3"})
        assert response.status == 200
        assert response.ok
        data = await response.json()
        assert data["method"] == "GET"
        assert data["target"] == "/echo?x=1&y=2+3"
        assert data["headers"]["user-agent"] == "shardnet-http"
        assert data["headers"]["host"] == base.removeprefix("http://")


async def test_post_bytes_text_and_json(base: str) -> None:
    async with HttpClient() as client:
        r = await client.post(base + "/echo", body=b"raw")
        assert (await r.json())["body"] == "raw"
        r = await client.put(base + "/echo", body="téxt")
        assert (await r.json())["body"] == "téxt"
        r = await client.request("PATCH", base + "/echo", json={"a": [1, 2]})
        data = await r.json()
        assert json.loads(data["body"]) == {"a": [1, 2]}
        assert data["headers"]["content-type"] == "application/json"
        r = await client.post(base + "/echo")
        assert (await r.json())["headers"]["content-length"] == "0"


async def test_streamed_request_body_is_chunked(base: str) -> None:
    async def gen() -> AsyncIterator[bytes]:
        for part in (b"one,", b"two,", b"three"):
            yield part

    async with HttpClient() as client:
        r = await client.post(base + "/echo", body=gen())
        data = await r.json()
        assert data["body"] == "one,two,three"
        assert data["headers"]["transfer-encoding"] == "chunked"


async def test_head_and_delete(base: str) -> None:
    async with HttpClient() as client:
        r = await client.head(base + "/echo")
        assert r.status == 200
        assert await r.read() == b""
        r = await client.delete(base + "/echo")
        assert (await r.json())["method"] == "DELETE"


async def test_statuses_and_raise_for_status(base: str) -> None:
    async with HttpClient(headers={"X-Default": "1"}) as client:
        r = await client.get(base + "/status/404")
        assert not r.ok
        with pytest.raises(HttpError) as info:
            r.raise_for_status()
        assert info.value.status == 404
        r.close()
        r = await client.get(base + "/status/204")
        r.raise_for_status()
        assert await r.read() == b""


async def test_read_timeout(base: str) -> None:
    async with HttpClient(ClientConfig(read_timeout=0.2)) as client:
        with pytest.raises(TimeoutError, match="no response"):
            await client.get(base + "/slow")


async def test_connect_refused() -> None:
    from shardnet.common.netutil import free_port

    async with HttpClient() as client:
        with pytest.raises(ConnectionRefusedError):
            await client.get(f"http://127.0.0.1:{free_port()}/")


async def test_body_limit_on_read(base: str) -> None:
    async with HttpClient(ClientConfig(max_body=10)) as client:
        r = await client.post(base + "/echo", body=b"x" * 100)
        with pytest.raises(HttpError) as info:
            await r.read()
        assert info.value.status == 502


@pytest.mark.parametrize(
    ("url", "origin", "target"),
    [
        ("http://h/", ("http", "h", 80), "/"),
        ("http://h", ("http", "h", 80), "/"),
        ("HTTP://h:8080/a/b?c=d#frag", ("http", "h", 8080), "/a/b?c=d"),
        ("http://[::1]:9/x", ("http", "::1", 9), "/x"),
    ],
)
def test_split_url(url: str, origin: tuple[str, str, int], target: str) -> None:
    o, t = split_url(url)
    assert (tuple(o), t) == (origin, target)


def test_authority_omits_default_port() -> None:
    assert split_url("http://h/")[0].authority == "h"
    assert split_url("http://[::1]:81/")[0].authority == "[::1]:81"


@pytest.mark.parametrize(
    "url", ["https://h/", "ftp://h/", "http:///path", "http://h:99999/"]
)
def test_unsupported_urls(url: str) -> None:
    with pytest.raises(ValueError, match=r"URL|port|supported"):
        split_url(url)


async def test_json_and_body_conflict(base: str) -> None:
    async with HttpClient() as client:
        with pytest.raises(ValueError, match="either"):
            await client.post(base + "/echo", body=b"x", json={})


async def test_closed_client_refuses() -> None:
    client = HttpClient()
    await client.close()
    with pytest.raises(RuntimeError, match="closed"):
        await client.get("http://127.0.0.1:1/")
