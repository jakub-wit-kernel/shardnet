# SPDX-License-Identifier: Apache-2.0
"""The WebSocket opening handshake (RFC 6455 section 4), both sides.

The server side validates an upgrade request and computes the response
fields; the client side builds the request fields and checks the 101
response. Everything here is pure, so each rule has a direct test.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import os
from collections.abc import Iterable, Sequence

from .errors import HttpError
from .headers import Headers

__all__ = [
    "GUID",
    "accept_key",
    "check_client_response",
    "client_request_headers",
    "negotiate_subprotocol",
    "server_response_headers",
    "validate_upgrade_request",
]

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
VERSION = "13"


def accept_key(key: str) -> str:
    """Sec-WebSocket-Accept for a client's Sec-WebSocket-Key."""
    digest = hashlib.sha1((key + GUID).encode("ascii"), usedforsecurity=False).digest()
    return base64.b64encode(digest).decode("ascii")


def _valid_key(key: str) -> bool:
    try:
        return len(base64.b64decode(key.encode("ascii"), validate=True)) == 16
    except (binascii.Error, UnicodeEncodeError):
        return False


def validate_upgrade_request(
    method: str,
    version: tuple[int, int],
    headers: Headers,
    *,
    allowed_origins: Iterable[str] | None = None,
) -> str:
    """Check a client's upgrade request; return its Sec-WebSocket-Key.

    Raises 400 for a malformed handshake, 426 (with the version we speak)
    for another protocol version, and 403 for an origin not allowed.
    """
    if method != "GET" or version < (1, 1):
        raise HttpError(400, "WebSocket upgrade needs GET over HTTP/1.1")
    if "websocket" not in headers.get_list("upgrade"):
        raise HttpError(400, "missing Upgrade: websocket")
    if not headers.has_token("connection", "upgrade"):
        raise HttpError(400, "missing Connection: upgrade")
    if headers.get("sec-websocket-version", "").strip() != VERSION:
        raise HttpError(
            426,
            "unsupported WebSocket version",
            headers=[("Sec-WebSocket-Version", VERSION)],
        )
    keys = headers.getall("sec-websocket-key")
    if len(keys) != 1 or not _valid_key(keys[0].strip()):
        raise HttpError(400, "missing or invalid Sec-WebSocket-Key")
    if allowed_origins is not None:
        origin = headers.get("origin")
        if origin is None or origin.rstrip("/") not in {
            o.rstrip("/") for o in allowed_origins
        }:
            raise HttpError(403, "origin not allowed")
    return keys[0].strip()


def negotiate_subprotocol(headers: Headers, supported: Sequence[str]) -> str | None:
    """The first protocol the client offered that we support, else None.

    Subprotocol names are case-sensitive tokens, unlike most of HTTP.
    """
    offered = [
        item.strip()
        for value in headers.getall("sec-websocket-protocol")
        for item in value.split(",")
        if item.strip()
    ]
    for protocol in offered:
        if protocol in supported:
            return protocol
    return None


def server_response_headers(key: str, subprotocol: str | None) -> Headers:
    """Fields of the 101 Switching Protocols response."""
    headers = Headers(
        [
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Accept", accept_key(key)),
        ]
    )
    if subprotocol is not None:
        headers.add("Sec-WebSocket-Protocol", subprotocol)
    return headers


def client_request_headers(
    subprotocols: Sequence[str] = (), origin: str | None = None
) -> tuple[str, Headers]:
    """A fresh key and the upgrade fields a client sends."""
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    headers = Headers(
        [
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Key", key),
            ("Sec-WebSocket-Version", VERSION),
        ]
    )
    if subprotocols:
        headers.add("Sec-WebSocket-Protocol", ", ".join(subprotocols))
    if origin is not None:
        headers.add("Origin", origin)
    return key, headers


def check_client_response(
    status: int, headers: Headers, key: str, subprotocols: Sequence[str]
) -> str | None:
    """Validate the server's answer to our upgrade; return the subprotocol.

    Raises ``ConnectionError`` describing the first problem found.
    """
    if status != 101:
        raise ConnectionError(f"WebSocket handshake failed with status {status}")
    if "websocket" not in headers.get_list("upgrade"):
        raise ConnectionError("handshake response lacks Upgrade: websocket")
    if not headers.has_token("connection", "upgrade"):
        raise ConnectionError("handshake response lacks Connection: upgrade")
    if headers.get("sec-websocket-accept", "").strip() != accept_key(key):
        raise ConnectionError("handshake response has a wrong Sec-WebSocket-Accept")
    if "sec-websocket-extensions" in headers:
        raise ConnectionError("server enabled an extension we did not offer")
    chosen = headers.get("sec-websocket-protocol")
    if chosen is not None and chosen.strip() not in subprotocols:
        raise ConnectionError(f"server chose an unoffered subprotocol {chosen!r}")
    return None if chosen is None else chosen.strip()
