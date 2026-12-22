# SPDX-License-Identifier: Apache-2.0
"""The ``Request`` and ``Response`` objects that handlers work with.

A :class:`Request` wraps a parsed head and a :class:`~.flow.ByteStream`
for the body, which the server fills while the handler runs: handlers
may stream a large upload chunk by chunk or ``await request.read()`` it
whole (bounded by the configured body limit).

A :class:`Response` has either a ``bytes`` body, sent with
Content-Length, or a ``stream`` (an async iterable of bytes) sent
chunked, or with its declared Content-Length when the handler sets one.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterable, Awaitable, Callable
from typing import Any
from urllib.parse import unquote, urlsplit

from .cookie import delete_cookie_header, format_set_cookie, parse_cookie_header
from .errors import HttpError
from .flow import ByteStream
from .forms import MultiDict, parse_header_params, parse_urlencoded
from .headers import HeaderInput, Headers
from .multipart import MultipartForm, MultipartLimits, parse_multipart
from .parser import RequestHead

__all__ = ["Handler", "Request", "Response"]


class Request:
    """One HTTP request as seen by a handler."""

    def __init__(
        self,
        head: RequestHead,
        body: ByteStream | None = None,
        *,
        client: tuple[str, int] | None = None,
        max_body: int | None = 1024 * 1024,
    ) -> None:
        self.method = head.method
        self.target = head.target
        self.version = head.version
        self.headers = head.headers
        self.keep_alive = head.keep_alive
        self.upgrade = head.upgrade
        self.expect_continue = head.expect_continue
        self.client = client
        self.body = body if body is not None else _empty_stream()
        self.max_body = max_body
        self.path_params: dict[str, Any] = {}
        """Values captured by the router, converted to their declared types."""
        self.state: dict[str, Any] = {}
        """Scratch space for middleware (request id, timings, ...)."""
        self.switch_protocols: Callable[..., Any] | None = None
        """Set by the server when this connection may change protocols;
        used by :func:`.websocket.upgrade`."""
        url = urlsplit(head.target) if not head.target.startswith("/") else None
        raw = head.target if url is None else (url.path or "/")
        self.raw_path, _, self.query_string = raw.partition("?")
        if url is not None:
            self.query_string = url.query
        self.path = unquote(self.raw_path, errors="replace")
        self.max_form_fields = 1000
        self._body_cache: bytes | None = None
        self._query: MultiDict[str] | None = None
        self._cookies: dict[str, str] | None = None

    @property
    def host(self) -> str:
        """The authority of an absolute-form target, else the Host header.

        RFC 9112 3.2.2 makes the target's authority win over Host.
        """
        if not self.target.startswith("/"):
            authority = urlsplit(self.target).netloc
            if authority:
                return authority
        return self.headers.get("host") or ""

    @property
    def content_type(self) -> str:
        """The lower-cased media type of the body, without parameters."""
        return parse_header_params(self.headers.get("content-type") or "")[0]

    @property
    def query(self) -> MultiDict[str]:
        """The parsed query string (parsed once, on first use)."""
        if self._query is None:
            self._query = parse_urlencoded(
                self.query_string, max_fields=self.max_form_fields
            )
        return self._query

    @property
    def cookies(self) -> dict[str, str]:
        """Cookies from every Cookie header (first occurrence wins)."""
        if self._cookies is None:
            self._cookies = {}
            for value in self.headers.getall("cookie"):
                for name, cookie in parse_cookie_header(value).items():
                    self._cookies.setdefault(name, cookie)
        return self._cookies

    async def form(self) -> MultiDict[str]:
        """Fields of an ``application/x-www-form-urlencoded`` body."""
        if self.content_type != "application/x-www-form-urlencoded":
            raise HttpError(415, "expected a form body")
        body = await self.read()
        try:
            text = body.decode("ascii")
        except UnicodeDecodeError:
            raise HttpError(400, "form body must be percent-encoded") from None
        return parse_urlencoded(text, max_fields=self.max_form_fields)

    async def multipart(self, limits: MultipartLimits | None = None) -> MultipartForm:
        """Fields and files of a ``multipart/form-data`` body, streamed
        from the socket through the incremental parser."""
        content_type = self.headers.get("content-type") or ""
        if self.content_type != "multipart/form-data":
            raise HttpError(415, "expected multipart/form-data")
        return await parse_multipart(self.body, content_type, limits)

    async def read(self) -> bytes:
        """The whole body; 413 past ``max_body``. Safe to call twice."""
        if self._body_cache is None:
            self._body_cache = await self.body.read_all(self.max_body)
        return self._body_cache

    async def text(self, encoding: str = "utf-8") -> str:
        try:
            return (await self.read()).decode(encoding)
        except UnicodeDecodeError:
            raise HttpError(400, "request body is not valid text") from None

    async def json(self) -> Any:
        """The body parsed as JSON; 415 for another media type, 400 if bad."""
        media = self.content_type
        if media != "application/json" and not media.endswith("+json"):
            raise HttpError(415, "expected application/json")
        try:
            return json.loads(await self.read())
        except (UnicodeDecodeError, ValueError):
            raise HttpError(400, "malformed JSON body") from None

    def __repr__(self) -> str:
        return f"<Request {self.method} {self.target}>"


def _empty_stream() -> ByteStream:
    stream = ByteStream()
    stream.feed_eof()
    return stream


class Response:
    """A status, header fields and a body (bytes or an async byte stream)."""

    def __init__(
        self,
        body: bytes | str = b"",
        *,
        status: int = 200,
        headers: HeaderInput = None,
        content_type: str | None = None,
        stream: AsyncIterable[bytes] | None = None,
    ) -> None:
        self.status = status
        self.headers = Headers(headers)
        if isinstance(body, str):
            body = body.encode("utf-8")
            if content_type is None:
                content_type = "text/plain; charset=utf-8"
        self.body = body
        self.stream = stream
        if content_type is not None:
            self.headers.set("Content-Type", content_type)

    @classmethod
    def text(cls, text: str, *, status: int = 200) -> Response:
        return cls(text, status=status, content_type="text/plain; charset=utf-8")

    @classmethod
    def html(cls, html: str, *, status: int = 200) -> Response:
        return cls(html, status=status, content_type="text/html; charset=utf-8")

    @classmethod
    def json(
        cls, data: Any, *, status: int = 200, indent: int | None = None
    ) -> Response:
        payload = json.dumps(data, indent=indent, ensure_ascii=False)
        return cls(payload, status=status, content_type="application/json")

    @classmethod
    def redirect(cls, location: str, *, status: int = 302) -> Response:
        if status not in (301, 302, 303, 307, 308):
            raise ValueError(f"{status} is not a redirect status")
        return cls(b"", status=status, headers=[("Location", location)])

    @classmethod
    def streaming(
        cls,
        stream: AsyncIterable[bytes],
        *,
        status: int = 200,
        content_type: str | None = None,
        headers: HeaderInput = None,
    ) -> Response:
        """A body produced by ``stream``; sent chunked unless the
        handler sets Content-Length."""
        return cls(
            status=status, headers=headers, content_type=content_type, stream=stream
        )

    def set_cookie(self, name: str, value: str, **attributes: Any) -> None:
        """Add a Set-Cookie field; see :func:`.cookie.format_set_cookie`."""
        self.headers.add("Set-Cookie", format_set_cookie(name, value, **attributes))

    def delete_cookie(
        self, name: str, *, path: str | None = "/", domain: str | None = None
    ) -> None:
        self.headers.add(
            "Set-Cookie", delete_cookie_header(name, path=path, domain=domain)
        )

    @classmethod
    def from_error(cls, error: HttpError) -> Response:
        response = cls.text(f"{error.status} {error.detail}\n", status=error.status)
        for name, value in error.headers:
            response.headers.add(name, value)
        return response

    def __repr__(self) -> str:
        return f"<Response {self.status}>"


Handler = Callable[[Request], Awaitable[Response]]
"""What a server, router or middleware calls for each request."""
