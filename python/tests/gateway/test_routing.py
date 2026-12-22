# SPDX-License-Identifier: Apache-2.0
"""Route matching: hosts, paths, methods, headers and table precedence."""

from __future__ import annotations

import pytest

from shardnet.gateway.paths import normalize
from shardnet.gateway.routing import HostPattern, Match, RouteTable, request_host
from shardnet.http.headers import Headers

NO_HEADERS = Headers()


def matches(m: Match, host: str = "h", path: str = "/", method: str = "GET") -> bool:
    return m.matches(request_host(host), normalize(path), method, NO_HEADERS)


@pytest.mark.parametrize(
    ("value", "host"),
    [
        ("Example.COM", "example.com"),
        ("example.com:8080", "example.com"),
        ("example.com.", "example.com"),
        ("[2001:db8::1]:443", "2001:db8::1"),
        ("[::1]", "::1"),
        ("127.0.0.1:80", "127.0.0.1"),
    ],
)
def test_request_host(value: str, host: str) -> None:
    assert request_host(value) == host


def test_exact_host_pattern() -> None:
    pattern = HostPattern.parse("API.example.com")
    assert pattern.matches("api.example.com")
    assert not pattern.matches("www.api.example.com")
    assert not pattern.wildcard


def test_wildcard_matches_subdomains_but_not_the_apex() -> None:
    pattern = HostPattern.parse("*.example.com")
    assert pattern.wildcard
    assert pattern.matches("a.example.com")
    assert pattern.matches("a.b.example.com")
    assert not pattern.matches("example.com")
    assert not pattern.matches("badexample.com")


@pytest.mark.parametrize("text", ["", "*.", "exa mple.com", "-a.com", "a..b", "*"])
def test_bad_host_patterns(text: str) -> None:
    with pytest.raises(ValueError, match="invalid host pattern"):
        HostPattern.parse(text)


def test_ip_literal_host_patterns() -> None:
    assert HostPattern.parse("127.0.0.1").matches("127.0.0.1")
    assert HostPattern.parse("::1").matches("::1")


def test_empty_match_matches_everything() -> None:
    assert matches(Match(), "any", "/x/y", "DELETE")


def test_prefix_and_exact_paths() -> None:
    prefix = Match.build(path_prefix="/api")
    assert matches(prefix, path="/api/users")
    assert not matches(prefix, path="/apiv2")
    exact = Match.build(path="/login")
    assert matches(exact, path="/login")
    assert not matches(exact, path="/login/")
    assert not matches(exact, path="/login/x")


def test_dot_segments_cannot_escape_a_prefix() -> None:
    public = Match.build(path_prefix="/public")
    assert not matches(public, path="/public/../admin")


def test_prefix_and_exact_are_exclusive() -> None:
    with pytest.raises(ValueError, match="either"):
        Match.build(path_prefix="/a", path="/a")


def test_exact_path_must_be_normalised() -> None:
    with pytest.raises(ValueError, match="normalised"):
        Match.build(path="/a/../b")


def test_methods_are_case_insensitive_in_config() -> None:
    m = Match.build(methods=["get", "Head"])
    assert matches(m, method="GET")
    assert matches(m, method="HEAD")
    assert not matches(m, method="POST")


def test_header_conditions() -> None:
    m = Match.build(headers={"X-Canary": "1", "X-Tenant": "*"})
    path = normalize("/")
    both = Headers([("X-Canary", "0"), ("x-canary", "1"), ("X-Tenant", "a")])
    assert m.matches("h", path, "GET", both)
    assert not m.matches("h", path, "GET", Headers([("X-Canary", "1")]))
    assert not m.matches(
        "h", path, "GET", Headers([("X-Canary", "2"), ("X-Tenant", "")])
    )


def test_strip_segments() -> None:
    assert Match.build(path_prefix="/a/b").strip_segments == 2
    assert Match.build(path="/x/y/z").strip_segments == 3
    assert Match.build(path_prefix="/").strip_segments == 0
    assert Match().strip_segments == 0


def test_first_matching_route_wins() -> None:
    table = RouteTable(
        [
            (Match.build(hosts=["admin.example.com"]), "admin"),
            (Match.build(hosts=["*.example.com"], path_prefix="/api"), "wild-api"),
            (Match.build(path_prefix="/api", methods=["POST"]), "api-post"),
            (Match.build(path_prefix="/api"), "api"),
            (Match.build(path_prefix="/"), "fallback"),
        ]
    )

    def route(host: str, path: str, method: str = "GET") -> str | None:
        return table.match(host, normalize(path), method, NO_HEADERS)

    assert route("admin.example.com:8080", "/api/x") == "admin"
    assert route("www.example.com", "/api/x") == "wild-api"
    assert route("other.test", "/api/x", "POST") == "api-post"
    assert route("other.test", "/api/x") == "api"
    assert route("other.test", "/home") == "fallback"
    assert len(table) == 5
    assert next(iter(table)) == "admin"


def test_no_match_returns_none() -> None:
    table = RouteTable([(Match.build(hosts=["a.test"]), 1)])
    assert table.match("b.test", normalize("/"), "GET", NO_HEADERS) is None
