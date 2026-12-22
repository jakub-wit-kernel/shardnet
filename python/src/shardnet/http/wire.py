# SPDX-License-Identifier: Apache-2.0
"""Serializing message heads and chunked bodies for the wire.

The parser is strict about what it accepts; this module is strict about
what we send. Header names must be tokens and values may not contain CR,
LF or NUL, so a value copied from user input cannot split a response or
inject a header (CWE-113). Violations raise ``ValueError`` in the
handler that set them, not on the peer.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from http import HTTPStatus

from .headers import Headers

__all__ = [
    "LAST_CHUNK",
    "check_field",
    "encode_chunk",
    "encode_request_head",
    "encode_response_head",
    "encode_trailers",
    "reason_phrase",
]

_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_UNSAFE_VALUE = re.compile(r"[\x00-\x08\x0a-\x1f\x7f]")
_TARGET = re.compile(r"[\x21-\x7e]+")

LAST_CHUNK = b"0\r\n\r\n"


def check_field(name: str, value: str) -> None:
    """Raise ``ValueError`` unless ``name: value`` is safe to send."""
    if not _TOKEN.fullmatch(name):
        raise ValueError(f"invalid header name {name!r}")
    if _UNSAFE_VALUE.search(value):
        raise ValueError(f"invalid character in value of header {name!r}")
    try:
        value.encode("latin-1")
    except UnicodeEncodeError:
        raise ValueError(f"header {name!r} is not Latin-1 encodable") from None


def _encode_fields(fields: Iterable[tuple[str, str]]) -> bytes:
    out = bytearray()
    for name, value in fields:
        check_field(name, value)
        out += f"{name}: {value}\r\n".encode("latin-1")
    return bytes(out)


def reason_phrase(status: int) -> str:
    try:
        return HTTPStatus(status).phrase
    except ValueError:
        return ""


def encode_response_head(
    status: int,
    headers: Headers,
    *,
    reason: str | None = None,
    version: tuple[int, int] = (1, 1),
) -> bytes:
    """``HTTP/1.1 200 OK`` plus fields plus the blank line."""
    if not 100 <= status <= 999:
        raise ValueError(f"invalid status {status}")
    phrase = reason_phrase(status) if reason is None else reason
    if _UNSAFE_VALUE.search(phrase):
        raise ValueError("invalid character in reason phrase")
    line = f"HTTP/{version[0]}.{version[1]} {status} {phrase}\r\n".encode("latin-1")
    return line + _encode_fields(headers.items()) + b"\r\n"


def encode_request_head(method: str, target: str, headers: Headers) -> bytes:
    """``GET /path HTTP/1.1`` plus fields plus the blank line."""
    if not _TOKEN.fullmatch(method):
        raise ValueError(f"invalid method {method!r}")
    if not _TARGET.fullmatch(target):
        raise ValueError(f"invalid request target {target!r}")
    line = f"{method} {target} HTTP/1.1\r\n".encode("ascii")
    return line + _encode_fields(headers.items()) + b"\r\n"


def encode_chunk(data: bytes) -> bytes:
    """One chunk of a chunked body. Empty data encodes to nothing, since a
    zero-size chunk would end the body early."""
    if not data:
        return b""
    return b"%x\r\n%s\r\n" % (len(data), data)


def encode_trailers(trailers: Headers) -> bytes:
    """The last chunk followed by trailer fields."""
    return b"0\r\n" + _encode_fields(trailers.items()) + b"\r\n"
