# SPDX-License-Identifier: Apache-2.0
"""Path normalisation, segment-wise prefix matching and rewriting."""

from __future__ import annotations

import pytest

from shardnet.gateway.paths import PathError, normalize, prefix_segments


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("/", "/"),
        ("/a/b", "/a/b"),
        ("/a/./b", "/a/b"),
        ("/a/../b", "/b"),
        ("/a/b/..", "/a/"),
        ("/a/b/.", "/a/b/"),
        ("/../../etc", "/etc"),
        ("/a/%2e%2E/b", "/b"),
        ("/a/%2e/b", "/a/b"),
        ("/a//b", "/a//b"),
        ("/a/", "/a/"),
    ],
)
def test_dot_segments_are_resolved(raw: str, expected: str) -> None:
    assert normalize(raw).target() == expected


def test_raw_encoding_is_kept_and_decoded_for_matching() -> None:
    path = normalize("/caf%C3%A9/a%20b", "x=1")
    assert path.decoded == ("café", "a b")
    assert path.path == "/café/a b"
    assert path.target() == "/caf%C3%A9/a%20b?x=1"


@pytest.mark.parametrize("raw", ["/a%2Fb", "/a%5c..", "/x%00", "relative", ""])
def test_ambiguous_paths_are_refused(raw: str) -> None:
    with pytest.raises(PathError):
        normalize(raw)


def test_invalid_utf8_escape_is_refused() -> None:
    with pytest.raises(PathError, match="UTF-8"):
        normalize("/%ff")


@pytest.mark.parametrize(
    ("prefix", "segments"),
    [("/", ()), ("/api", ("api",)), ("/api/", ("api",)), ("/a/b", ("a", "b"))],
)
def test_prefix_segments(prefix: str, segments: tuple[str, ...]) -> None:
    assert prefix_segments(prefix) == segments


def test_prefix_must_be_absolute() -> None:
    with pytest.raises(ValueError, match="must start"):
        prefix_segments("api")


def test_prefixes_match_whole_segments() -> None:
    api = prefix_segments("/api")
    assert normalize("/api").matches_prefix(api)
    assert normalize("/api/").matches_prefix(api)
    assert normalize("/api/x/y").matches_prefix(api)
    assert not normalize("/apix").matches_prefix(api)
    assert not normalize("/ap").matches_prefix(api)
    assert normalize("/anything").matches_prefix(())


@pytest.mark.parametrize(
    ("raw", "replacement", "expected"),
    [
        ("/api", "", "/"),
        ("/api/", "", "/"),
        ("/api/users/7", "", "/users/7"),
        ("/api", "/v2", "/v2"),
        ("/api/", "/v2", "/v2/"),
        ("/api/users", "/v2/", "/v2/users"),
        ("/api/a%20b", "/", "/a%20b"),
    ],
)
def test_prefix_rewriting(raw: str, replacement: str, expected: str) -> None:
    assert normalize(raw).target(strip=1, replacement=replacement) == expected


def test_rewriting_keeps_the_query() -> None:
    assert normalize("/api/q", "a=1&b").target(1, "/x") == "/x/q?a=1&b"
