# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import os
from pathlib import Path

import pytest

from shardnet.http.conditional import if_range_holds, parse_range
from shardnet.http.dates import format_http_date
from shardnet.http.errors import HttpError
from shardnet.http.headers import Headers
from shardnet.http.static import StaticFiles

from .helpers import serve
from .test_static import body_of, req

DATA = bytes(range(256)) * 4  # 1024 bytes
MTIME = 1_700_000_000


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("bytes=0-99", (0, 99)),
        ("bytes=100-", (100, 1023)),
        ("bytes=-100", (924, 1023)),
        ("bytes=-5000", (0, 1023)),
        ("bytes=1000-5000", (1000, 1023)),
        ("bytes=5 - 9 ", (5, 9)),
        ("bytes = 5-9", None),
        ("bytes=1023-1023", (1023, 1023)),
        ("bytes=9-5", None),
        ("bytes=-", None),
        ("items=0-5", None),
        ("bytes=0-1,5-6", None),
        ("bytes=abc", None),
        ("bytes=0-" + "9" * 30, None),
    ],
)
def test_parse_range(header: str, expected: tuple[int, int] | None) -> None:
    assert parse_range(header, 1024) == expected


@pytest.mark.parametrize(
    ("header", "size"), [("bytes=1024-", 1024), ("bytes=-0", 1024), ("bytes=-1", 0)]
)
def test_unsatisfiable_range(header: str, size: int) -> None:
    with pytest.raises(HttpError) as info:
        parse_range(header, size)
    assert info.value.status == 416
    assert info.value.headers == [("Content-Range", f"bytes */{size}")]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, True),
        ('"v1"', True),
        ('"v2"', False),
        ('W/"v1"', False),
        (format_http_date(MTIME), True),
        (format_http_date(MTIME - 1), False),
        ("not a date", False),
    ],
)
def test_if_range(value: str | None, expected: bool) -> None:
    headers = Headers([] if value is None else [("If-Range", value)])
    assert if_range_holds(headers, etag='"v1"', last_modified=MTIME) is expected


@pytest.fixture
def site(tmp_path: Path) -> StaticFiles:
    path = tmp_path / "blob.bin"
    path.write_bytes(DATA)
    os.utime(path, (MTIME, MTIME))
    return StaticFiles(tmp_path)


async def test_partial_content(site: StaticFiles) -> None:
    response = await site(req("/blob.bin", headers=[("Range", "bytes=10-19")]))
    assert response.status == 206
    assert response.headers["content-range"] == "bytes 10-19/1024"
    assert response.headers["content-length"] == "10"
    assert await body_of(response) == DATA[10:20]


async def test_suffix_range(site: StaticFiles) -> None:
    response = await site(req("/blob.bin", headers=[("Range", "bytes=-4")]))
    assert await body_of(response) == DATA[-4:]


async def test_full_response_advertises_ranges(site: StaticFiles) -> None:
    response = await site(req("/blob.bin"))
    assert response.status == 200
    assert response.headers["accept-ranges"] == "bytes"
    assert "content-range" not in response.headers
    assert await body_of(response) == DATA


async def test_stale_if_range_gets_everything(site: StaticFiles) -> None:
    fields = [("Range", "bytes=0-9"), ("If-Range", '"stale"')]
    response = await site(req("/blob.bin", headers=fields))
    assert response.status == 200
    assert await body_of(response) == DATA


async def test_multiple_ranges_get_everything(site: StaticFiles) -> None:
    response = await site(req("/blob.bin", headers=[("Range", "bytes=0-1,4-5")]))
    assert response.status == 200
    await body_of(response)


async def test_unsatisfiable_is_416(site: StaticFiles) -> None:
    with pytest.raises(HttpError) as info:
        await site(req("/blob.bin", headers=[("Range", "bytes=2000-")]))
    assert info.value.status == 416


async def test_range_ignored_for_head(site: StaticFiles) -> None:
    response = await site(req("/blob.bin", "HEAD", [("Range", "bytes=0-9")]))
    assert response.status == 200
    assert response.headers["content-length"] == "1024"
    await body_of(response)


async def test_ranges_over_http(site: StaticFiles) -> None:
    async with serve(site) as (_server, client):
        r = await client.request(
            b"GET /blob.bin HTTP/1.1\r\nHost: t\r\nRange: bytes=1000-\r\n\r\n"
        )
        assert (r.status, r.body) == (206, DATA[1000:])
        r = await client.request(
            b"GET /blob.bin HTTP/1.1\r\nHost: t\r\nRange: bytes=5000-\r\n\r\n"
        )
        assert (r.status, r.header("content-range")) == (416, "bytes */1024")
