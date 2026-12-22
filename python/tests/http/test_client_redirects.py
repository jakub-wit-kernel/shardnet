# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from shardnet.http.agent import ClientConfig, HttpClient, TooManyRedirectsError
from shardnet.http.httpd import HttpServer
from shardnet.http.message import Request, Response
from shardnet.http.router import Router

from .helpers import running_server


def make_app() -> Router:
    router = Router()

    @router.route("/to/{status:int}", ["GET", "POST", "PUT", "HEAD"])
    async def to(request: Request) -> Response:
        target = request.query.get("next", "/final")
        return Response.redirect(target, status=request.path_params["status"])

    @router.route("/final", ["GET", "POST", "PUT", "HEAD"])
    async def final(request: Request) -> Response:
        body = await request.read()
        auth = request.headers.get("authorization", "-")
        return Response(f"{request.method} {body.decode()} auth={auth}")

    @router.get("/loop")
    async def loop(request: Request) -> Response:
        return Response.redirect("/loop", status=302)

    @router.get("/nowhere")
    async def nowhere(request: Request) -> Response:
        return Response(b"", status=302)

    @router.get("/tls")
    async def tls(request: Request) -> Response:
        return Response.redirect("https://example.invalid/", status=301)

    return router


@pytest.fixture
async def server() -> AsyncIterator[HttpServer]:
    async with running_server(make_app()) as srv:
        yield srv


def url(server: HttpServer, path: str) -> str:
    return f"http://127.0.0.1:{server.port}{path}"


@pytest.mark.parametrize(
    ("status", "method", "expected"),
    [
        (301, "GET", "GET "),
        (302, "GET", "GET "),
        (303, "POST", "GET "),
        (301, "POST", "GET "),
        (302, "POST", "GET "),
        (307, "POST", "POST data"),
        (308, "PUT", "PUT data"),
        (303, "HEAD", ""),
    ],
)
async def test_redirect_method_rules(
    server: HttpServer, status: int, method: str, expected: str
) -> None:
    body = None if method in ("GET", "HEAD") else b"data"
    async with HttpClient() as client:
        r = await client.request(method, url(server, f"/to/{status}"), body=body)
        assert r.status == 200
        text = await r.text()
        assert text.startswith(expected)
        assert [h.status for h in r.history] == [status]
        assert r.url == url(server, "/final")


async def test_redirect_chain_and_reuse(server: HttpServer) -> None:
    async with HttpClient() as client:
        chain = url(server, "/to/302?next=/to/307?next=/final")
        r = await client.get(chain)
        assert await r.text() == "GET  auth=-"
        assert [h.status for h in r.history] == [302, 307]
        assert client.idle_connections(chain) == 1


async def test_redirect_loop_is_bounded(server: HttpServer) -> None:
    async with HttpClient(ClientConfig(max_redirects=3)) as client:
        with pytest.raises(TooManyRedirectsError, match="more than 3"):
            await client.get(url(server, "/loop"))


async def test_not_following(server: HttpServer) -> None:
    async with HttpClient() as client:
        r = await client.get(url(server, "/to/302"), follow_redirects=False)
        assert r.status == 302
        assert r.headers["location"] == "/final"
        assert r.history == []
        r.close()


async def test_redirect_without_location_or_to_https_stops(server: HttpServer) -> None:
    async with HttpClient() as client:
        r = await client.get(url(server, "/nowhere"))
        assert r.status == 302
        r.close()
        r = await client.get(url(server, "/tls"))
        assert r.status == 301
        r.close()


async def test_streamed_body_is_not_replayed(server: HttpServer) -> None:
    async def gen() -> AsyncIterator[bytes]:
        yield b"once"

    async with HttpClient() as client:
        r = await client.post(url(server, "/to/307"), body=gen())
        assert r.status == 307
        r.close()


async def test_credentials_dropped_across_origins(server: HttpServer) -> None:
    async with running_server(make_app()) as other, HttpClient() as client:
        same = await client.get(
            url(server, "/to/302"), headers={"Authorization": "Bearer t"}
        )
        assert (await same.text()).endswith("auth=Bearer t")
        cross = url(other, "/final")
        r = await client.get(
            url(server, f"/to/302?next={cross}"), headers={"Authorization": "Bearer t"}
        )
        assert (await r.text()).endswith("auth=-")
