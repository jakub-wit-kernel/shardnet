# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from shardnet.http.cookie import (
    delete_cookie_header,
    format_set_cookie,
    parse_cookie_header,
)
from shardnet.http.message import Response

from .test_message import make_request


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("a=1", {"a": "1"}),
        ("a=1; b=two; c=", {"a": "1", "b": "two", "c": ""}),
        ('q="quoted"', {"q": "quoted"}),
        ("a=1; a=2", {"a": "1"}),
        ("bad; ok=1; =x; sp ace=1; v=has space", {"ok": "1"}),
        ("x=a,b; y=c", {"y": "c"}),
        ("", {}),
    ],
)
def test_parse(header: str, expected: dict[str, str]) -> None:
    assert parse_cookie_header(header) == expected


def test_parse_is_bounded() -> None:
    header = "; ".join(f"c{i}={i}" for i in range(100))
    assert len(parse_cookie_header(header, max_cookies=10)) == 10


def test_request_cookies_merge_headers() -> None:
    r = make_request(headers=[("Host", "h"), ("Cookie", "a=1"), ("Cookie", "a=9; b=2")])
    assert r.cookies == {"a": "1", "b": "2"}
    assert r.cookies is r.cookies


def test_format_defaults_are_safe() -> None:
    assert format_set_cookie("sid", "abc") == "sid=abc; Path=/; SameSite=Lax; HttpOnly"


def test_format_all_attributes() -> None:
    when = datetime(2030, 1, 2, 3, 4, 5, tzinfo=UTC)
    value = format_set_cookie(
        "id",
        "v1",
        max_age=3600,
        expires=when,
        path="/app",
        domain="example.com",
        secure=True,
        httponly=False,
        samesite="none",
        partitioned=True,
    )
    assert value == (
        "id=v1; Max-Age=3600; Expires=Wed, 02 Jan 2030 03:04:05 GMT; "
        "Domain=example.com; Path=/app; SameSite=None; Secure; Partitioned"
    )


@pytest.mark.parametrize(
    ("name", "value", "kwargs", "message"),
    [
        ("bad name", "v", {}, "name"),
        ("n", "a;b", {}, "characters"),
        ("n", "a b", {}, "characters"),
        ("n", "v", {"path": "/x;Domain=evil"}, "Path"),
        ("n", "v", {"domain": ""}, "Domain"),
        ("n", "v", {"samesite": "sometimes"}, "SameSite"),
        ("n", "v", {"samesite": "None"}, "requires Secure"),
        ("n", "v", {"partitioned": True}, "requires Secure"),
    ],
)
def test_format_rejects_unsafe(
    name: str, value: str, kwargs: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        format_set_cookie(name, value, **kwargs)


def test_delete_cookie() -> None:
    value = delete_cookie_header("sid", path="/a")
    assert value.startswith("sid=; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT")
    assert "Path=/a" in value


def test_response_cookie_helpers() -> None:
    r = Response(b"")
    r.set_cookie("a", "1", secure=True)
    r.delete_cookie("b")
    values = r.headers.getall("set-cookie")
    assert values[0] == "a=1; Path=/; SameSite=Lax; Secure; HttpOnly"
    assert values[1].startswith("b=; Max-Age=0")
