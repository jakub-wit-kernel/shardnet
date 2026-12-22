# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.http.errors import HttpError
from shardnet.http.forms import MultiDict, parse_header_params, parse_urlencoded

from .test_message import make_request

FORM = [("Content-Type", "application/x-www-form-urlencoded")]


def test_multidict_basics() -> None:
    md = MultiDict([("a", "1"), ("b", "2"), ("a", "3")])
    assert md["a"] == "1"
    assert md.get("a") == "1"
    assert md.get("zz") is None
    assert md.get("zz", "d") == "d"
    assert md.getall("a") == ["1", "3"]
    assert md.keys() == ["a", "b"] == list(md)
    assert md.to_dict() == {"a": "1", "b": "2"}
    assert len(md) == 3
    assert "b" in md
    assert "c" not in md
    md.add("c", "4")
    assert md.items()[-1] == ("c", "4")
    with pytest.raises(KeyError):
        _ = md["nope"]
    assert md == MultiDict(md.items())
    assert repr(MultiDict([("k", "v")])) == "MultiDict([('k', 'v')])"


def test_parse_urlencoded() -> None:
    md = parse_urlencoded("a=1&b=two+words&a=%E2%9C%93&flag&empty=")
    assert md.getall("a") == ["1", "✓"]
    assert md["b"] == "two words"
    assert md["flag"] == ""
    assert md["empty"] == ""
    assert len(parse_urlencoded("")) == 0
    assert parse_urlencoded("x=%ff")["x"] == "�"


def test_field_limit_is_400() -> None:
    parse_urlencoded("&".join(f"k{i}=v" for i in range(10)), max_fields=10)
    with pytest.raises(HttpError) as info:
        parse_urlencoded("&".join(f"k{i}=v" for i in range(11)), max_fields=10)
    assert info.value.status == 400


@pytest.mark.parametrize(
    ("value", "main", "params"),
    [
        ("text/html", "text/html", {}),
        ("Text/HTML; Charset=UTF-8", "text/html", {"charset": "UTF-8"}),
        (
            'form-data; name="a;b"; filename="x \\"y\\".txt"',
            "form-data",
            {"name": "a;b", "filename": 'x "y".txt'},
        ),
        (
            "attachment; filename=plain.txt; filename*=UTF-8''%E2%82%AC%20rates.txt",
            "attachment",
            {"filename": "€ rates.txt"},
        ),
        ("x; filename*=bogus; flag; =v", "x", {}),
        ("x; filename*=nope-charset''abc", "x", {}),
    ],
)
def test_parse_header_params(value: str, main: str, params: dict[str, str]) -> None:
    assert parse_header_params(value) == (main, params)


def test_request_query_is_lazy_and_cached() -> None:
    r = make_request("/s?q=a+b&page=2&q=c")
    assert r.query.getall("q") == ["a b", "c"]
    assert r.query is r.query
    assert len(make_request("/").query) == 0


async def test_request_form() -> None:
    r = make_request(body=b"name=Ann&tags=x&tags=y", headers=[("Host", "h"), *FORM])
    form = await r.form()
    assert form["name"] == "Ann"
    assert form.getall("tags") == ["x", "y"]


@pytest.mark.parametrize(
    ("body", "headers", "status"),
    [
        (b"a=1", [("Content-Type", "text/plain")], 415),
        (b"a=\xff", FORM, 400),
    ],
)
async def test_request_form_errors(
    body: bytes, headers: list[tuple[str, str]], status: int
) -> None:
    with pytest.raises(HttpError) as info:
        await make_request(body=body, headers=headers).form()
    assert info.value.status == status
