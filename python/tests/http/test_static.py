# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import os
from pathlib import Path

import pytest

from shardnet.http.errors import HttpError
from shardnet.http.headers import Headers
from shardnet.http.message import Request, Response
from shardnet.http.parser import RequestHead
from shardnet.http.router import Router
from shardnet.http.static import StaticFiles, guess_type

from .helpers import serve

CONTENT = b"0123456789" * 1000


@pytest.fixture
def root(tmp_path: Path) -> Path:
    (tmp_path / "hello.txt").write_bytes(CONTENT)
    (tmp_path / "page.html").write_text("<h1>hi</h1>")
    (tmp_path / "data.bin").write_bytes(b"\x00\x01")
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "index.html").write_text("docs index")
    (tmp_path / "empty").mkdir()
    (tmp_path / ".secret").write_text("hidden")
    (tmp_path / "with space.txt").write_text("spaced")
    outside = tmp_path.parent / f"{tmp_path.name}-outside.txt"
    outside.write_text("outside")
    (tmp_path / "escape.txt").symlink_to(outside)
    (tmp_path / "inner-link.txt").symlink_to(tmp_path / "page.html")
    return tmp_path


def req(
    target: str, method: str = "GET", headers: list[tuple[str, str]] | None = None
) -> Request:
    fields = Headers([("Host", "h"), *(headers or [])])
    return Request(RequestHead(method, target, (1, 1), fields))


async def body_of(response: Response) -> bytes:
    if response.stream is None:
        return response.body
    return b"".join([chunk async for chunk in response.stream])


async def status_of(app: StaticFiles, target: str) -> int:
    try:
        return (await app(req(target))).status
    except HttpError as e:
        return e.status


async def test_serves_a_file(root: Path) -> None:
    response = await StaticFiles(root)(req("/hello.txt"))
    assert response.status == 200
    assert response.headers["content-type"] == "text/plain; charset=utf-8"
    assert response.headers["content-length"] == str(len(CONTENT))
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["cache-control"] == "public, max-age=60"
    assert await body_of(response) == CONTENT


async def test_percent_encoded_names(root: Path) -> None:
    assert await body_of(await StaticFiles(root)(req("/with%20space.txt"))) == b"spaced"


async def test_directory_redirect_and_index(root: Path) -> None:
    app = StaticFiles(root)
    redirect = await app(req("/docs?x=1"))
    assert (redirect.status, redirect.headers["location"]) == (301, "/docs/?x=1")
    assert await body_of(await app(req("/docs/"))) == b"docs index"
    assert await status_of(app, "/empty/") == 404


@pytest.mark.parametrize(
    "target",
    [
        "/../etc/passwd",
        "/docs/../../x",
        "/%2e%2e/x",
        "/docs/%2e%2e/%2e%2e/x",
        "/.secret",
        "/escape.txt",
        "/nope.txt",
        "/hello.txt/more",
        "/a%00b",
        "/..%5c..%5cx",
    ],
)
async def test_unsafe_or_missing_paths_are_404(root: Path, target: str) -> None:
    assert await status_of(StaticFiles(root), target) == 404


async def test_hidden_files_on_request(root: Path) -> None:
    app = StaticFiles(root, allow_hidden=True)
    assert await body_of(await app(req("/.secret"))) == b"hidden"


async def test_symlink_inside_root_is_served(root: Path) -> None:
    assert (
        await body_of(await StaticFiles(root)(req("/inner-link.txt"))) == b"<h1>hi</h1>"
    )


async def test_unreadable_file_is_403(root: Path) -> None:
    if os.geteuid() == 0:
        pytest.skip("root can read anything")
    locked = root / "locked.txt"
    locked.write_text("x")
    locked.chmod(0)
    assert await status_of(StaticFiles(root), "/locked.txt") == 403


async def test_only_get_and_head(root: Path) -> None:
    with pytest.raises(HttpError) as info:
        await StaticFiles(root)(req("/hello.txt", "POST"))
    assert info.value.status == 405
    assert info.value.headers == [("Allow", "GET, HEAD")]


async def test_mounted_under_router(root: Path) -> None:
    router = Router()
    router.add("GET", "/static/{path:path}", StaticFiles(root))
    response = await router(req("/static/page.html"))
    assert await body_of(response) == b"<h1>hi</h1>"


def test_root_must_be_a_directory(root: Path) -> None:
    with pytest.raises(NotADirectoryError):
        StaticFiles(root / "hello.txt")
    with pytest.raises(FileNotFoundError):
        StaticFiles(root / "missing")


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("a.html", "text/html; charset=utf-8"),
        ("a.css", "text/css; charset=utf-8"),
        ("a.json", "application/json; charset=utf-8"),
        ("a.png", "image/png"),
        ("a.unknownext", "application/octet-stream"),
    ],
)
def test_guess_type(name: str, expected: str) -> None:
    assert guess_type(name) == expected


async def test_head_and_get_over_http(root: Path) -> None:
    async with serve(StaticFiles(root, chunk_size=1000)) as (_server, client):
        r = await client.request(b"GET /hello.txt HTTP/1.1\r\nHost: t\r\n\r\n")
        assert r.body == CONTENT
        assert not r.head.chunked
        r = await client.request(b"HEAD /hello.txt HTTP/1.1\r\nHost: t\r\n\r\n", "HEAD")
        assert r.header("content-length") == str(len(CONTENT))
        assert r.body == b""
        r = await client.request(b"GET /missing HTTP/1.1\r\nHost: t\r\n\r\n")
        assert r.status == 404


async def test_listing_is_off_by_default(root: Path) -> None:
    assert await status_of(StaticFiles(root), "/empty/") == 404


async def test_directory_listing(root: Path) -> None:
    (root / "empty" / "<b>&.txt").write_text("x")
    (root / "empty" / "sub").mkdir()
    (root / "empty" / ".hidden").write_text("x")
    page = (await StaticFiles(root, listing=True)(req("/empty/"))).body.decode()
    assert "Index of /empty/" in page
    assert '<a href="../">../</a>' in page
    assert '<a href="%3Cb%3E%26.txt">&lt;b&gt;&amp;.txt</a>' in page
    assert '<a href="sub/">sub/</a>' in page
    assert page.index("sub/") < page.index("&lt;b&gt;")
    assert ".hidden" not in page


async def test_index_file_wins_over_listing(root: Path) -> None:
    response = await StaticFiles(root, listing=True)(req("/docs/"))
    assert await body_of(response) == b"docs index"


async def test_listing_is_bounded(root: Path) -> None:
    for i in range(5):
        (root / "empty" / f"f{i}").write_text("x")
    page = (await StaticFiles(root, listing=True, max_listing=3)(req("/empty/"))).body
    assert page.count(b"<a href=") == 4  # three entries plus the parent link
    assert b"(first 3 entries)" in page


async def test_root_listing_has_no_parent_link(root: Path) -> None:
    (root / "index.html").unlink(missing_ok=True)
    page = (await StaticFiles(root, listing=True)(req("/"))).body
    assert b'href="../"' not in page
    assert b"hello.txt" in page
