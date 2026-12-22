# SPDX-License-Identifier: Apache-2.0
"""Hop-by-hop stripping and the forwarding headers added to requests."""

from __future__ import annotations

import re

from shardnet.gateway.forwarding import (
    add_forwarding,
    add_via,
    request_id,
    strip_hop_by_hop,
)
from shardnet.http.headers import Headers


def test_fixed_hop_by_hop_fields_are_removed() -> None:
    headers = Headers(
        [
            ("Host", "example.com"),
            ("Connection", "keep-alive"),
            ("Keep-Alive", "timeout=5"),
            ("TE", "trailers"),
            ("Trailer", "X-Sum"),
            ("Transfer-Encoding", "chunked"),
            ("Upgrade", "websocket"),
            ("Proxy-Authorization", "Basic eA=="),
            ("Proxy-Connection", "keep-alive"),
            ("Content-Length", "12"),
            ("Accept", "*/*"),
        ]
    )
    assert strip_hop_by_hop(headers).items() == [
        ("Host", "example.com"),
        ("Accept", "*/*"),
    ]


def test_fields_named_in_connection_are_removed() -> None:
    headers = Headers(
        [
            ("Connection", "close, X-Internal"),
            ("Connection", "x-other"),
            ("X-Internal", "1"),
            ("X-Other", "2"),
            ("X-Kept", "3"),
        ]
    )
    assert strip_hop_by_hop(headers).items() == [("X-Kept", "3")]


def test_connection_cannot_strip_protected_fields() -> None:
    headers = Headers(
        [("Connection", "Host, Content-Type"), ("Host", "h"), ("Content-Type", "a/b")]
    )
    assert strip_hop_by_hop(headers).items() == [("Host", "h"), ("Content-Type", "a/b")]


def test_strip_returns_a_copy() -> None:
    headers = Headers([("Connection", "close"), ("A", "1")])
    strip_hop_by_hop(headers)
    assert headers.get("connection") == "close"


def test_via_is_appended_with_the_received_version() -> None:
    headers = Headers([("Via", "1.0 edge"), ("Via", "1.1 cdn")])
    add_via(headers, (1, 1), "gw")
    assert headers.getall("via") == ["1.0 edge, 1.1 cdn, 1.1 gw"]
    fresh = Headers()
    add_via(fresh, (1, 0), "gw")
    assert fresh.get("via") == "1.0 gw"


def test_forwarding_from_an_untrusted_peer_replaces_client_values() -> None:
    headers = Headers(
        [
            ("X-Forwarded-For", "1.2.3.4"),
            ("X-Forwarded-Proto", "https"),
            ("X-Forwarded-Host", "evil.example"),
        ]
    )
    add_forwarding(headers, peer="198.51.100.1", peer_trusted=False, host="api.test")
    assert headers.getall("x-forwarded-for") == ["198.51.100.1"]
    assert headers.get("x-forwarded-proto") == "http"
    assert headers.get("x-forwarded-host") == "api.test"


def test_forwarding_from_a_trusted_peer_extends_its_values() -> None:
    headers = Headers(
        [
            ("X-Forwarded-For", "203.0.113.1"),
            ("X-Forwarded-For", "198.51.100.2"),
            ("X-Forwarded-Proto", "https"),
            ("X-Forwarded-Host", "public.example"),
        ]
    )
    add_forwarding(headers, peer="10.0.0.1", peer_trusted=True, host="internal")
    assert headers.get("x-forwarded-for") == "203.0.113.1, 198.51.100.2, 10.0.0.1"
    assert headers.get("x-forwarded-proto") == "https"
    assert headers.get("x-forwarded-host") == "public.example"


def test_trusted_peer_without_fields_gets_defaults() -> None:
    headers = Headers()
    add_forwarding(headers, peer="10.0.0.1", peer_trusted=True, host="")
    assert headers.get("x-forwarded-for") == "10.0.0.1"
    assert headers.get("x-forwarded-proto") == "http"
    assert "x-forwarded-host" not in headers


def test_request_id_keeps_well_formed_ids() -> None:
    assert request_id(Headers([("X-Request-ID", "abc-123.x:y_z")])) == "abc-123.x:y_z"


def test_request_id_replaces_bad_or_missing_ids() -> None:
    for headers in (
        Headers(),
        Headers([("X-Request-ID", "has space")]),
        Headers([("X-Request-ID", "x" * 200)]),
    ):
        assert re.fullmatch(r"[0-9a-f]{32}", request_id(headers))
    assert request_id(Headers()) != request_id(Headers())
