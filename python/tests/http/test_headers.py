# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.http.errors import (
    BodyTooLargeError,
    HeadersTooLargeError,
    HttpError,
    ParseError,
    UriTooLongError,
    VersionNotSupportedError,
)
from shardnet.http.headers import Headers, parse_list


def test_lookup_is_case_insensitive_and_keeps_spelling() -> None:
    h = Headers([("Content-Type", "text/plain"), ("X-A", "1")])
    assert h["content-type"] == "text/plain"
    assert h.get("CONTENT-TYPE") == "text/plain"
    assert "x-a" in h
    assert "missing" not in h
    assert list(h) == ["Content-Type", "X-A"]


def test_repeated_fields_keep_order() -> None:
    h = Headers()
    h.add("Set-Cookie", "a=1")
    h.add("Via", "x")
    h.add("set-cookie", "b=2")
    assert h.getall("SET-COOKIE") == ["a=1", "b=2"]
    assert h.get("set-cookie") == "a=1"
    assert len(h) == 3


def test_set_replaces_all_and_remove_deletes() -> None:
    h = Headers({"A": "1"})
    h.add("a", "2")
    h["A"] = "3"
    assert h.getall("a") == ["3"]
    del h["a"]
    assert "a" not in h
    with pytest.raises(KeyError):
        del h["a"]
    with pytest.raises(KeyError):
        _ = h["a"]


def test_setdefault() -> None:
    h = Headers()
    assert h.setdefault("Server", "x") == "x"
    assert h.setdefault("server", "y") == "x"
    assert h.getall("server") == ["x"]


def test_list_values_span_fields() -> None:
    h = Headers([("Connection", "keep-alive, Upgrade"), ("connection", " close ,")])
    assert h.get_list("connection") == ["keep-alive", "upgrade", "close"]
    assert h.has_token("Connection", "UPGRADE")
    assert not h.has_token("Connection", "te")
    assert parse_list(" , a ,,B ") == ["a", "b"]


def test_encode_and_equality() -> None:
    h = Headers([("Host", "x"), ("Accept", "*/*")])
    assert h.encode() == b"Host: x\r\nAccept: */*\r\n"
    assert h == Headers([("host", "x"), ("accept", "*/*")])
    assert h != Headers([("accept", "*/*"), ("host", "x")])
    copy = h.copy()
    copy.add("X", "y")
    assert "x" not in h


def test_http_error_defaults_to_phrase() -> None:
    e = HttpError(404)
    assert e.status == 404
    assert e.detail == "Not Found"
    assert str(e) == "404 Not Found"
    assert HttpError(799).detail == "Unknown Status"
    assert HttpError(405, headers=[("Allow", "GET")]).headers == [("Allow", "GET")]


@pytest.mark.parametrize(
    ("cls", "status"),
    [
        (ParseError, 400),
        (UriTooLongError, 414),
        (HeadersTooLargeError, 431),
        (BodyTooLargeError, 413),
        (VersionNotSupportedError, 505),
    ],
)
def test_parse_errors_carry_status(cls: type[ParseError], status: int) -> None:
    e = cls("boom")
    assert e.status == status
    assert e.detail == "boom"
    assert cls("x", status=418).status == 418
