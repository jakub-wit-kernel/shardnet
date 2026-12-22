# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import os
from pathlib import Path

import pytest

from shardnet.http.conditional import etag_for_stat, etag_matches, evaluate
from shardnet.http.dates import format_http_date
from shardnet.http.errors import HttpError
from shardnet.http.headers import Headers
from shardnet.http.static import StaticFiles

from .test_static import body_of, req

TAG = '"abc"'
MTIME = 1_700_000_000.5
BEFORE = format_http_date(MTIME - 10)
SAME = format_http_date(MTIME)
AFTER = format_http_date(MTIME + 10)


@pytest.mark.parametrize(
    ("header", "etag", "weak", "expected"),
    [
        ('"abc"', '"abc"', False, True),
        ('"x", "abc"', '"abc"', False, True),
        ('W/"abc"', '"abc"', False, False),
        ('"abc"', 'W/"abc"', False, False),
        ('W/"abc"', '"abc"', True, True),
        ('"abc"', 'W/"abc"', True, True),
        ("*", '"abc"', False, True),
        ('"other"', '"abc"', True, False),
        (",,", '"abc"', True, False),
    ],
)
def test_etag_matching(header: str, etag: str, weak: bool, expected: bool) -> None:
    assert etag_matches(header, etag, weak=weak) is expected


@pytest.mark.parametrize(
    ("method", "fields", "expected"),
    [
        ("GET", [], None),
        ("GET", [("If-None-Match", TAG)], 304),
        ("HEAD", [("If-None-Match", 'W/"abc"')], 304),
        ("PUT", [("If-None-Match", TAG)], 412),
        ("PUT", [("If-None-Match", "*")], 412),
        ("GET", [("If-None-Match", '"old"')], None),
        ("GET", [("If-Modified-Since", SAME)], 304),
        ("GET", [("If-Modified-Since", AFTER)], 304),
        ("GET", [("If-Modified-Since", BEFORE)], None),
        ("GET", [("If-Modified-Since", "garbage")], None),
        ("POST", [("If-Modified-Since", AFTER)], None),
        # If-None-Match takes precedence over If-Modified-Since.
        ("GET", [("If-None-Match", '"old"'), ("If-Modified-Since", AFTER)], None),
        ("PUT", [("If-Match", TAG)], None),
        ("PUT", [("If-Match", '"old"')], 412),
        ("PUT", [("If-Match", 'W/"abc"')], 412),
        ("PUT", [("If-Unmodified-Since", BEFORE)], 412),
        ("PUT", [("If-Unmodified-Since", SAME)], None),
        # If-Match takes precedence over If-Unmodified-Since.
        ("PUT", [("If-Match", TAG), ("If-Unmodified-Since", BEFORE)], None),
    ],
)
def test_evaluate(
    method: str, fields: list[tuple[str, str]], expected: int | None
) -> None:
    assert evaluate(method, Headers(fields), etag=TAG, last_modified=MTIME) == expected


def test_evaluate_without_validators() -> None:
    assert evaluate("GET", Headers([("If-None-Match", TAG)])) is None
    assert evaluate("PUT", Headers([("If-Match", "*")])) == 412


def test_etag_changes_with_content(tmp_path: Path) -> None:
    f = tmp_path / "f"
    f.write_bytes(b"one")
    first = etag_for_stat(f.stat())
    f.write_bytes(b"three")
    assert etag_for_stat(f.stat()) != first
    assert first.startswith('"')
    assert first.endswith('"')


@pytest.fixture
def site(tmp_path: Path) -> StaticFiles:
    page = tmp_path / "a.txt"
    page.write_text("content")
    os.utime(page, (MTIME, MTIME))
    return StaticFiles(tmp_path)


async def test_static_sends_validators(site: StaticFiles) -> None:
    response = await site(req("/a.txt"))
    assert response.headers["last-modified"] == format_http_date(MTIME)
    assert response.headers["etag"].startswith('"')
    assert await body_of(response) == b"content"


async def test_static_304(site: StaticFiles) -> None:
    full = await site(req("/a.txt"))
    await body_of(full)  # consume the stream so the file is closed
    etag = full.headers["etag"]
    for fields in ([("If-None-Match", etag)], [("If-Modified-Since", SAME)]):
        response = await site(req("/a.txt", headers=fields))
        assert response.status == 304
        assert response.body == b""
        assert response.stream is None
        assert response.headers["etag"] == etag
        assert "cache-control" in response.headers


async def test_static_412(site: StaticFiles) -> None:
    with pytest.raises(HttpError) as info:
        await site(req("/a.txt", headers=[("If-Match", '"stale"')]))
    assert info.value.status == 412
    with pytest.raises(HttpError) as info:
        await site(req("/a.txt", headers=[("If-Unmodified-Since", BEFORE)]))
    assert info.value.status == 412
