# SPDX-License-Identifier: Apache-2.0
"""Errors that carry an HTTP status.

The parser raises :class:`ParseError` subclasses whose ``status`` is the
response a server should send before closing the connection, so the
connection layer can turn any malformed input into the right 4xx/5xx
without knowing which check failed. Application code raises
:class:`HttpError` to short-circuit a handler with a status response.
"""

from __future__ import annotations

from collections.abc import Iterable
from http import HTTPStatus

from shardnet.common.errors import ProtocolError, ShardnetError

__all__ = [
    "BodyTooLargeError",
    "HeadersTooLargeError",
    "HttpError",
    "ParseError",
    "UnsupportedError",
    "UriTooLongError",
    "VersionNotSupportedError",
]


class HttpError(ShardnetError):
    """An error that should become an HTTP response with ``status``.

    ``headers`` are added to that response (``Allow`` for 405, say).
    """

    def __init__(
        self,
        status: int,
        detail: str = "",
        headers: Iterable[tuple[str, str]] = (),
    ) -> None:
        self.status = int(status)
        self.detail = detail or _phrase(self.status)
        self.headers = list(headers)
        super().__init__(f"{self.status} {self.detail}")


class ParseError(HttpError, ProtocolError):
    """The peer sent bytes that are not valid HTTP/1.1 (400 by default)."""

    default_status = HTTPStatus.BAD_REQUEST

    def __init__(self, detail: str, status: int | None = None) -> None:
        super().__init__(self.default_status if status is None else status, detail)


class UriTooLongError(ParseError):
    """The request line exceeded its limit (414)."""

    default_status = HTTPStatus.REQUEST_URI_TOO_LONG


class HeadersTooLargeError(ParseError):
    """A header line, the header block or the header count was too big (431)."""

    default_status = HTTPStatus.REQUEST_HEADER_FIELDS_TOO_LARGE


class BodyTooLargeError(ParseError):
    """The message body exceeded its limit (413)."""

    default_status = HTTPStatus.REQUEST_ENTITY_TOO_LARGE


class UnsupportedError(ParseError):
    """A transfer coding or method the parser does not implement (501)."""

    default_status = HTTPStatus.NOT_IMPLEMENTED


class VersionNotSupportedError(ParseError):
    """An HTTP major version other than 1 (505)."""

    default_status = HTTPStatus.HTTP_VERSION_NOT_SUPPORTED


def _phrase(status: int) -> str:
    try:
        return HTTPStatus(status).phrase
    except ValueError:
        return "Unknown Status"
