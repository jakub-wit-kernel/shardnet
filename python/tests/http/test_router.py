# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import uuid

import pytest

from shardnet.http.errors import HttpError
from shardnet.http.headers import Headers
from shardnet.http.message import Request, Response
from shardnet.http.parser import RequestHead
from shardnet.http.router import Route, Router


def req(method: str, target: str) -> Request:
    return Request(RequestHead(method, target, (1, 1), Headers([("Host", "h")])))


async def show(request: Request) -> Response:
    return Response.json({k: str(v) for k, v in request.path_params.items()})


async def call(router: Router, method: str, target: str) -> Response:
    return await router(req(method, target))


@pytest.fixture
def router() -> Router:
    r = Router()
    r.add("GET", "/", show)
    r.add(["GET", "POST"], "/users", show)
    r.add("GET", "/users/{id:int}", show, name="user")
    r.add("DELETE", "/users/{id:int}", show)
    r.add("GET", "/users/{id:int}/posts/{slug}", show, name="post")
    r.add("GET", "/files/{path:path}", show, name="file")
    r.add("GET", "/items/{key:uuid}", show)
    r.add("GET", "/café", show)
    return r


async def test_literal_and_typed_params(router: Router) -> None:
    assert (await call(router, "GET", "/")).body == b"{}"
    r = req("GET", "/users/42/posts/hello%20world")
    await router(r)
    assert r.path_params == {"id": 42, "slug": "hello world"}
    r = req("GET", "/users/-7")
    await router(r)
    assert r.path_params == {"id": -7}


async def test_path_param_takes_the_rest(router: Router) -> None:
    r = req("GET", "/files/a/b%20c/d.txt")
    await router(r)
    assert r.path_params == {"path": "a/b c/d.txt"}
    r = req("GET", "/files/")
    await router(r)
    assert r.path_params == {"path": ""}


async def test_encoded_slash_stays_in_one_segment(router: Router) -> None:
    r = req("GET", "/users/1/posts/a%2Fb")
    await router(r)
    assert r.path_params["slug"] == "a/b"


async def test_uuid_param(router: Router) -> None:
    key = uuid.uuid4()
    r = req("GET", f"/items/{key}")
    await router(r)
    assert r.path_params == {"key": key}
    with pytest.raises(HttpError) as info:
        await call(router, "GET", "/items/not-a-uuid")
    assert info.value.status == 404


async def test_non_ascii_literal(router: Router) -> None:
    assert (await call(router, "GET", "/caf%C3%A9")).status == 200


@pytest.mark.parametrize(
    "target", ["/nope", "/users/abc", "/users/1/", "/users/1/posts", "/users//posts/x"]
)
async def test_unmatched_paths_are_404(router: Router, target: str) -> None:
    with pytest.raises(HttpError) as info:
        await call(router, "GET", target)
    assert info.value.status == 404


async def test_wrong_method_is_405_with_allow(router: Router) -> None:
    with pytest.raises(HttpError) as info:
        await call(router, "PUT", "/users/1")
    assert info.value.status == 405
    assert info.value.headers == [("Allow", "DELETE, GET, HEAD, OPTIONS")]
    with pytest.raises(HttpError) as info:
        await call(router, "DELETE", "/users")
    assert info.value.headers == [("Allow", "GET, HEAD, OPTIONS, POST")]


async def test_head_falls_back_to_get(router: Router) -> None:
    r = req("HEAD", "/users/5")
    assert (await router(r)).status == 200
    assert r.path_params == {"id": 5}


async def test_automatic_options(router: Router) -> None:
    response = await call(router, "OPTIONS", "/users")
    assert response.status == 204
    assert response.headers["allow"] == "GET, HEAD, OPTIONS, POST"


async def test_unknown_method_is_501(router: Router) -> None:
    with pytest.raises(HttpError) as info:
        await call(router, "BREW", "/")
    assert info.value.status == 501
    router.add("BREW", "/pot", show)
    with pytest.raises(HttpError) as info:
        await call(router, "BREW", "/")
    assert info.value.status == 405


async def test_first_registered_dynamic_route_wins() -> None:
    router = Router()
    router.add("GET", "/a/{x:int}", show, name="int")
    router.add("GET", "/a/{x}", show, name="str")
    r = req("GET", "/a/1")
    await router(r)
    assert r.state["route"].name == "int"
    r = req("GET", "/a/z")
    await router(r)
    assert r.state["route"].name == "str"


def test_url_for(router: Router) -> None:
    assert router.url_for("user", id=3) == "/users/3"
    assert router.url_for("post", id=1, slug="a b/c") == "/users/1/posts/a%20b%2Fc"
    assert router.url_for("file", path="x/y z") == "/files/x/y%20z"
    with pytest.raises(KeyError, match="slug"):
        router.url_for("post", id=1)
    with pytest.raises(KeyError, match="no route"):
        router.url_for("ghost")


async def test_decorators() -> None:
    router = Router()

    @router.get("/g")
    async def g(request: Request) -> Response:
        return Response("g")

    @router.post("/p")
    async def p(request: Request) -> Response:
        return Response("p")

    @router.put("/p")
    async def u(request: Request) -> Response:
        return Response("u")

    @router.delete("/p")
    async def d(request: Request) -> Response:
        return Response("d")

    for method, path, body in [
        ("GET", "/g", b"g"),
        ("POST", "/p", b"p"),
        ("PUT", "/p", b"u"),
        ("DELETE", "/p", b"d"),
    ]:
        assert (await call(router, method, path)).body == body


@pytest.mark.parametrize(
    ("pattern", "message"),
    [
        ("no-slash", "start with"),
        ("/a/{x:float}", "unknown placeholder"),
        ("/a/{x}/{x}", "duplicate"),
        ("/a/{p:path}/b", "must come last"),
        ("/a/{bad", "malformed"),
    ],
)
def test_bad_patterns(pattern: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Route(pattern)


def test_duplicate_registration_is_an_error() -> None:
    router = Router()
    router.add("GET", "/x", show, name="x")
    with pytest.raises(ValueError, match="already routed"):
        router.add("get", "/x", show)
    router.add("GET", "/y", show)
    with pytest.raises(ValueError, match="already used"):
        router.add("POST", "/y", show, name="x")
