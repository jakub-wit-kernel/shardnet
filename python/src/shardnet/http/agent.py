# SPDX-License-Identifier: Apache-2.0
"""The asyncio HTTP/1.1 client.

:class:`HttpClient` sends requests and returns :class:`ClientResponse`
objects whose bodies stream from the socket. Each request runs on a
:class:`ClientConnection`, an asyncio ``Protocol`` that feeds the same
sans-IO parser the server uses, in its response mode.

Only ``http://`` URLs are supported: the package is a building block
for services talking to each other and to a gateway inside one trust
domain.

Typical use::

    async with HttpClient() as client:
        response = await client.get("http://127.0.0.1:8080/items?page=2")
        items = await response.json()
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterable, AsyncIterator, Mapping
from dataclasses import dataclass, field
from typing import Any, NamedTuple, cast
from urllib.parse import urlencode, urlsplit

from shardnet.common.log import get_logger

from .errors import HttpError, ParseError
from .flow import ByteStream, WriteFlow
from .headers import HeaderInput, Headers
from .parser import (
    ConnectionClosed,
    Data,
    EndOfMessage,
    Limits,
    ResponseHead,
    ResponseParser,
)
from .wire import LAST_CHUNK, encode_chunk, encode_request_head

__all__ = [
    "ClientConfig",
    "ClientConnection",
    "ClientResponse",
    "HttpClient",
    "Origin",
]

log = get_logger("http.client")

Body = bytes | str | AsyncIterable[bytes] | None


class Origin(NamedTuple):
    """Where a connection goes: scheme, host and port."""

    scheme: str
    host: str
    port: int

    @property
    def authority(self) -> str:
        host = f"[{self.host}]" if ":" in self.host else self.host
        return host if self.port == 80 else f"{host}:{self.port}"


@dataclass(frozen=True)
class ClientConfig:
    """Tunables for :class:`HttpClient`."""

    limits: Limits = field(default_factory=lambda: Limits(max_body=None))
    """Response parsing limits; the body is streamed, so unlimited here."""
    max_body: int = 16 * 1024 * 1024
    """Most bytes :meth:`ClientResponse.read` will buffer."""
    connect_timeout: float = 10.0
    read_timeout: float = 30.0
    """Seconds to wait for the response head, and for each body read."""
    body_buffer: int = 256 * 1024
    user_agent: str | None = "shardnet-http"


def split_url(url: str) -> tuple[Origin, str]:
    """The origin and request target of an ``http://`` URL."""
    parts = urlsplit(url)
    if parts.scheme.lower() != "http":
        raise ValueError(f"only http:// URLs are supported, not {url!r}")
    if not parts.hostname:
        raise ValueError(f"URL has no host: {url!r}")
    try:
        port = parts.port or 80
    except ValueError:
        raise ValueError(f"invalid port in {url!r}") from None
    target = parts.path or "/"
    if parts.query:
        target += "?" + parts.query
    return Origin("http", parts.hostname, port), target


class ClientConnection(asyncio.Protocol):
    """One connection to an origin, carrying one request at a time."""

    def __init__(self, origin: Origin, config: ClientConfig) -> None:
        self.origin = origin
        self._config = config
        self._parser = ResponseParser(config.limits)
        self._flow = WriteFlow()
        self._transport: asyncio.Transport | None = None
        self._head: asyncio.Future[ResponseHead] | None = None
        self._body: ByteStream | None = None
        self._fresh = True
        self.requests = 0
        self.closed = asyncio.get_running_loop().create_future()

    @classmethod
    async def open(cls, origin: Origin, config: ClientConfig) -> ClientConnection:
        loop = asyncio.get_running_loop()
        try:
            _, protocol = await asyncio.wait_for(
                loop.create_connection(
                    lambda: cls(origin, config), origin.host, origin.port
                ),
                config.connect_timeout,
            )
        except TimeoutError:
            raise TimeoutError(f"connecting to {origin.authority} timed out") from None
        return protocol

    @property
    def is_closed(self) -> bool:
        return (
            self.closed.done()
            or self._transport is None
            or self._transport.is_closing()
        )

    # -- asyncio.Protocol ----------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._transport = cast(asyncio.Transport, transport)

    def data_received(self, data: bytes) -> None:
        self._parser.feed(data)
        self._pump()

    def eof_received(self) -> bool:
        self._parser.feed_eof()
        self._pump()
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        self._flow.connection_lost(exc)
        error = ConnectionResetError(f"connection to {self.origin.authority} lost")
        if self._head is not None and not self._head.done():
            self._head.set_exception(error)
        if self._body is not None:
            self._body.set_exception(error)
        if not self.closed.done():
            self.closed.set_result(None)

    def pause_writing(self) -> None:
        self._flow.pause_writing()

    def resume_writing(self) -> None:
        self._flow.resume_writing()

    # -- parsing ---------------------------------------------------------

    def _pump(self) -> None:
        try:
            while True:
                event = self._parser.next_event()
                if isinstance(event, ResponseHead):
                    if event.informational and not self._parser.switched:
                        continue  # 100 Continue, 103 Early Hints: not ours to surface
                    if self._head is not None and not self._head.done():
                        self._head.set_result(event)
                    if self._parser.switched:
                        return
                elif isinstance(event, Data):
                    if self._body is not None:
                        self._body.feed(event.data)
                elif isinstance(event, EndOfMessage):
                    if self._body is not None:
                        self._body.feed_eof(event.trailers)
                    return
                elif isinstance(event, ConnectionClosed):
                    self._fail(ConnectionResetError("server closed the connection"))
                    return
                else:
                    return
        except ParseError as e:
            self._fail(e)
            self.close()

    def _fail(self, error: BaseException) -> None:
        if self._head is not None and not self._head.done():
            self._head.set_exception(error)
        elif self._body is not None:
            self._body.set_exception(error)

    # -- requests --------------------------------------------------------

    async def request(
        self, method: str, target: str, headers: Headers, body: Body
    ) -> tuple[ResponseHead, ByteStream]:
        """Send one request; return the response head and body stream."""
        if self._transport is None or self.is_closed:
            raise ConnectionResetError("connection is closed")
        if not self._fresh:
            self._parser.start_next(method)
        else:
            self._parser.method = method.upper()
        self._fresh = False
        self.requests += 1
        loop = asyncio.get_running_loop()
        self._head = loop.create_future()
        self._body = ByteStream(
            high_water=self._config.body_buffer,
            pause=self._transport.pause_reading,
            resume=self._transport.resume_reading,
        )
        payload, stream = _frame_body(method, headers, body)
        self._transport.write(encode_request_head(method, target, headers) + payload)
        if stream is not None:
            await self._send_stream(stream)
        await self._flow.drain()
        try:
            head = await asyncio.wait_for(
                asyncio.shield(self._head), self._config.read_timeout
            )
        except TimeoutError:
            self.close()
            raise TimeoutError(
                f"no response from {self.origin.authority} within "
                f"{self._config.read_timeout}s"
            ) from None
        return head, self._body

    async def _send_stream(self, stream: AsyncIterable[bytes]) -> None:
        if self._transport is None:
            raise ConnectionResetError("connection is closed")
        async for chunk in stream:
            self._transport.write(encode_chunk(chunk))
            await self._flow.drain()
        self._transport.write(LAST_CHUNK)

    @property
    def reusable(self) -> bool:
        """Whether another request may follow on this connection."""
        return (
            not self.is_closed
            and self._parser.keep_alive
            and self._body is not None
            and self._body.at_eof
        )

    def close(self) -> None:
        if self._transport is not None and not self._transport.is_closing():
            self._transport.close()


def _frame_body(
    method: str, headers: Headers, body: Body
) -> tuple[bytes, AsyncIterable[bytes] | None]:
    """Set the framing fields for ``body``; return bytes to send now and
    a stream to send after the head."""
    if body is None:
        if method.upper() in ("POST", "PUT", "PATCH"):
            headers.set("Content-Length", "0")
        return b"", None
    if isinstance(body, str):
        body = body.encode("utf-8")
    if isinstance(body, bytes):
        headers.set("Content-Length", str(len(body)))
        return body, None
    headers.set("Transfer-Encoding", "chunked")
    headers.remove("Content-Length")
    return b"", body


class ClientResponse:
    """A response whose body is read from the connection on demand.

    Read the body with :meth:`read`, :meth:`text`, :meth:`json` or by
    iterating; call :meth:`close` (or use ``async with``) when a body is
    abandoned so the connection is not left half-read.
    """

    def __init__(
        self,
        method: str,
        url: str,
        head: ResponseHead,
        body: ByteStream,
        *,
        connection: ClientConnection,
        config: ClientConfig,
    ) -> None:
        self.method = method
        self.url = url
        self.status = head.status
        self.reason = head.reason
        self.version = head.version
        self.headers = head.headers
        self.history: list[ClientResponse] = []
        """Redirect responses that led here, oldest first."""
        self._body = body
        self._connection: ClientConnection | None = connection
        self._config = config
        self._content: bytes | None = None

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 400

    @property
    def trailers(self) -> Headers:
        return self._body.trailers

    async def _next_chunk(self) -> bytes:
        try:
            chunk = await asyncio.wait_for(self._body.read(), self._config.read_timeout)
        except TimeoutError:
            self.close()
            raise TimeoutError("response body read timed out") from None
        except BaseException:
            self.close()
            raise
        if not chunk:
            self.close()
        return chunk

    async def iter_bytes(self) -> AsyncIterator[bytes]:
        """The body as it arrives, chunk by chunk."""
        while chunk := await self._next_chunk():
            yield chunk

    async def read(self) -> bytes:
        """The whole body, at most ``max_body`` bytes."""
        if self._content is None:
            parts: list[bytes] = []
            total = 0
            async for chunk in self.iter_bytes():
                total += len(chunk)
                if total > self._config.max_body:
                    self.close()
                    raise HttpError(
                        502, f"response body exceeds {self._config.max_body} bytes"
                    )
                parts.append(chunk)
            self._content = b"".join(parts)
        return self._content

    async def text(self, encoding: str = "utf-8") -> str:
        return (await self.read()).decode(encoding, errors="replace")

    async def json(self) -> Any:
        return json.loads(await self.read())

    def raise_for_status(self) -> None:
        """Raise :class:`HttpError` for 4xx and 5xx statuses."""
        if self.status >= 400:
            raise HttpError(self.status, f"{self.method} {self.url} -> {self.status}")

    def close(self) -> None:
        """Finish with the response and its connection."""
        connection, self._connection = self._connection, None
        if connection is not None:
            connection.close()

    async def __aenter__(self) -> ClientResponse:
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"<ClientResponse {self.status} {self.url}>"


class HttpClient:
    """Sends HTTP/1.1 requests; see the module docstring."""

    def __init__(
        self,
        config: ClientConfig | None = None,
        *,
        headers: HeaderInput = None,
    ) -> None:
        self.config = config or ClientConfig()
        self.headers = Headers(headers)
        """Fields added to every request unless the request sets them."""
        if self.config.user_agent:
            self.headers.setdefault("User-Agent", self.config.user_agent)
        self._closed = False

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: HeaderInput = None,
        body: Body = None,
        json: Any = None,
        params: Mapping[str, str] | None = None,
    ) -> ClientResponse:
        """Send a request and return once the response head has arrived."""
        if self._closed:
            raise RuntimeError("client is closed")
        method = method.upper()
        if params:
            url += ("&" if "?" in url else "?") + urlencode(params)
        fields = Headers(headers)
        if json is not None:
            if body is not None:
                raise ValueError("pass either body or json, not both")
            body = _dumps(json)
            fields.setdefault("Content-Type", "application/json")
        origin, target = split_url(url)
        fields.setdefault("Host", origin.authority)
        for name, value in self.headers.items():
            fields.setdefault(name, value)
        connection = await ClientConnection.open(origin, self.config)
        try:
            head, stream = await connection.request(method, target, fields, body)
        except BaseException:
            connection.close()
            raise
        return ClientResponse(
            method, url, head, stream, connection=connection, config=self.config
        )

    async def get(self, url: str, **kwargs: Any) -> ClientResponse:
        return await self.request("GET", url, **kwargs)

    async def head(self, url: str, **kwargs: Any) -> ClientResponse:
        return await self.request("HEAD", url, **kwargs)

    async def post(self, url: str, **kwargs: Any) -> ClientResponse:
        return await self.request("POST", url, **kwargs)

    async def put(self, url: str, **kwargs: Any) -> ClientResponse:
        return await self.request("PUT", url, **kwargs)

    async def delete(self, url: str, **kwargs: Any) -> ClientResponse:
        return await self.request("DELETE", url, **kwargs)

    async def close(self) -> None:
        self._closed = True

    async def __aenter__(self) -> HttpClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        with contextlib.suppress(Exception):
            await self.close()


def _dumps(data: Any) -> bytes:
    return json.dumps(data, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
