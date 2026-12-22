# SPDX-License-Identifier: Apache-2.0
"""The asyncio HTTP/1.1 client.

:class:`HttpClient` sends requests and returns :class:`ClientResponse`
objects whose bodies stream from the socket. Each request runs on a
:class:`ClientConnection`, an asyncio ``Protocol`` that feeds the same
sans-IO parser the server uses, in its response mode.

Connections are pooled per origin: at most ``max_per_origin`` are open
at once (further requests wait for a free one), finished keep-alive
connections are parked for reuse, and parked ones expire after
``idle_timeout``. A request on a reused connection that the server
closed before answering is retried once on a fresh connection when it
is idempotent and its body can be sent again.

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
import collections
import contextlib
import json
import time
from collections.abc import AsyncIterable, AsyncIterator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, NamedTuple, cast
from urllib.parse import urlencode, urljoin, urlsplit

from shardnet.common.errors import ShardnetError
from shardnet.common.log import get_logger

from .compress import ContentDecoder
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
from .websocket import WebSocket
from .wire import LAST_CHUNK, encode_chunk, encode_request_head
from .ws_handshake import check_client_response, client_request_headers

__all__ = [
    "ClientConfig",
    "ClientConnection",
    "ClientResponse",
    "HttpClient",
    "Origin",
    "TooManyRedirectsError",
    "connect_websocket",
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
    max_per_origin: int = 10
    """Concurrent connections per origin; more requests wait their turn."""
    max_idle_per_origin: int = 10
    max_redirects: int = 10
    decompress: bool = True
    """Ask for gzip/deflate and decode bodies transparently."""
    idle_timeout: float = 30.0
    """Seconds a parked keep-alive connection may be reused."""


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
        self.idle_since = 0.0
        self._upgraded: WebSocket | None = None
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
        if self._upgraded is not None:
            self._upgraded.feed_data(data)
            return
        self._parser.feed(data)
        self._pump()

    def eof_received(self) -> bool:
        if self._upgraded is not None:
            self._upgraded.feed_eof()
            return True
        self._parser.feed_eof()
        self._pump()
        return False

    def connection_lost(self, exc: Exception | None) -> None:
        self._flow.connection_lost(exc)
        if self._upgraded is not None:
            self._upgraded.connection_lost(exc)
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

    def switch_to_websocket(
        self,
        *,
        subprotocol: str | None,
        max_message: int,
        close_timeout: float,
    ) -> WebSocket:
        """Hand the connection to a WebSocket after a 101 response."""
        if self._transport is None or not self._parser.switched:
            raise RuntimeError("the server did not switch protocols")
        ws = WebSocket(
            self._transport,
            self._flow,
            client=True,
            subprotocol=subprotocol,
            max_message=max_message,
            close_timeout=close_timeout,
        )
        self._upgraded = ws
        self._transport.resume_reading()
        leftover = self._parser.take_buffered()
        if leftover:
            ws.feed_data(leftover)
        return ws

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
        release: Callable[[ClientConnection], None],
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
        self._release = release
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

    async def discard(self, limit: int = 64 * 1024) -> None:
        """Skip a small body so the connection can be reused; close the
        connection instead if more than ``limit`` bytes are left."""
        if self._connection is None:
            return
        skipped = 0
        try:
            async for chunk in self.iter_raw():
                skipped += len(chunk)
                if skipped > limit:
                    break
        except (ConnectionError, TimeoutError, ParseError):
            pass
        self.close()

    async def iter_raw(self) -> AsyncIterator[bytes]:
        """The body as it arrives, still content-encoded."""
        while chunk := await self._next_chunk():
            yield chunk

    async def iter_bytes(self) -> AsyncIterator[bytes]:
        """The body as it arrives, decoded if the client asked for
        compression and the server used it."""
        coding = (self.headers.get("content-encoding") or "").strip().lower()
        if not self._config.decompress or coding in ("", "identity"):
            async for chunk in self.iter_raw():
                yield chunk
            return
        try:
            decoder = ContentDecoder(coding, self._config.max_body)
            async for chunk in self.iter_raw():
                if out := decoder.decode(chunk):
                    yield out
            if tail := decoder.flush():
                yield tail
        except ValueError as e:
            self.close()
            raise HttpError(502, str(e)) from None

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
        """Finish with the response. The connection goes back to the pool
        if the body was read to the end, and is closed otherwise."""
        connection, self._connection = self._connection, None
        if connection is not None:
            if not connection.reusable:
                connection.close()
            self._release(connection)

    async def __aenter__(self) -> ClientResponse:
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"<ClientResponse {self.status} {self.url}>"


class _OriginPool:
    """Connections to one origin: a bound on open ones, and idle ones."""

    def __init__(self, origin: Origin, config: ClientConfig) -> None:
        self.origin = origin
        self.config = config
        self.idle: collections.deque[ClientConnection] = collections.deque()
        self.slots = asyncio.Semaphore(config.max_per_origin)

    async def acquire(self) -> tuple[ClientConnection, bool]:
        """A connection and whether it was reused from the idle set."""
        await self.slots.acquire()
        try:
            now = time.monotonic()
            while self.idle:
                # Most recently used first: it is the least likely to have
                # been closed by the server's idle timer.
                connection = self.idle.pop()
                if not connection.is_closed and (
                    now - connection.idle_since < self.config.idle_timeout
                ):
                    return connection, True
                connection.close()
            return await ClientConnection.open(self.origin, self.config), False
        except BaseException:
            self.slots.release()
            raise

    def release(self, connection: ClientConnection, *, closing: bool = False) -> None:
        if (
            not closing
            and connection.reusable
            and len(self.idle) < self.config.max_idle_per_origin
        ):
            connection.idle_since = time.monotonic()
            self.idle.append(connection)
        else:
            connection.close()
        self.slots.release()

    def close(self) -> None:
        while self.idle:
            self.idle.pop().close()


_IDEMPOTENT = frozenset({"GET", "HEAD", "OPTIONS", "PUT", "DELETE", "TRACE"})
_REDIRECTS = frozenset({301, 302, 303, 307, 308})


class TooManyRedirectsError(ShardnetError):
    """A redirect chain was longer than ``ClientConfig.max_redirects``."""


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
        if self.config.decompress:
            self.headers.setdefault("Accept-Encoding", "gzip, deflate")
        self._closed = False
        self._pools: dict[Origin, _OriginPool] = {}

    def idle_connections(self, url: str) -> int:
        """Parked connections to the origin of ``url`` (for monitoring)."""
        pool = self._pools.get(split_url(url)[0])
        return 0 if pool is None else len(pool.idle)

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: HeaderInput = None,
        body: Body = None,
        json: Any = None,
        params: Mapping[str, str] | None = None,
        follow_redirects: bool = True,
    ) -> ClientResponse:
        """Send a request and return once the final response head arrived.

        Redirects are followed up to ``max_redirects`` times (see
        :meth:`_redirect` for the rules); the responses passed on the way
        are in ``response.history``.
        """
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
        for name, value in self.headers.items():
            fields.setdefault(name, value)
        history: list[ClientResponse] = []
        while True:
            response = await self._send(method, url, fields.copy(), body)
            if not follow_redirects or response.status not in _REDIRECTS:
                break
            hop = self._redirect(response, method, fields, body)
            if hop is None:
                break
            if len(history) >= self.config.max_redirects:
                response.close()
                raise TooManyRedirectsError(
                    f"more than {self.config.max_redirects} redirects from {url}"
                )
            await response.discard()
            history.append(response)
            url, method, fields, body = hop
        response.history = history
        return response

    def _redirect(
        self, response: ClientResponse, method: str, fields: Headers, body: Body
    ) -> tuple[str, str, Headers, Body] | None:
        """The next hop for a redirect response, or None to stop there.

        303, and 301/302 after a POST, turn into a bodyless GET (as
        browsers do); 307 and 308 repeat the method and body, which is
        only possible when the body is not a one-shot stream. Credentials
        are not forwarded to another origin.
        """
        location = response.headers.get("location")
        if not location:
            return None
        url = urljoin(response.url, location.strip())
        try:
            new_origin, _ = split_url(url)
        except ValueError:
            return None  # e.g. https: leave it to the caller
        fields = fields.copy()
        status = response.status
        if status == 303 or (status in (301, 302) and method == "POST"):
            method = "GET" if method != "HEAD" else method
            body = None
            for name in ("Content-Type", "Content-Length", "Transfer-Encoding"):
                fields.remove(name)
        elif body is not None and not isinstance(body, bytes | str):
            return None
        if new_origin != split_url(response.url)[0]:
            for name in ("Authorization", "Cookie", "Proxy-Authorization"):
                fields.remove(name)
        return url, method, fields, body

    async def _send(
        self, method: str, url: str, fields: Headers, body: Body
    ) -> ClientResponse:
        """One request on a pooled connection, retried once if stale."""
        origin, target = split_url(url)
        fields.set("Host", origin.authority)
        pool = self._pools.get(origin)
        if pool is None:
            pool = self._pools[origin] = _OriginPool(origin, self.config)
        replayable = body is None or isinstance(body, bytes | str)
        while True:
            connection, reused = await pool.acquire()
            try:
                head, stream = await connection.request(method, target, fields, body)
            except ConnectionError:
                pool.release(connection, closing=True)
                # A parked connection the server closed just as we used it:
                # nothing was processed, so a safe request can go again.
                if reused and replayable and method in _IDEMPOTENT:
                    log.debug("retrying %s %s on a fresh connection", method, url)
                    continue
                raise
            except BaseException:
                pool.release(connection, closing=True)
                raise
            return ClientResponse(
                method,
                url,
                head,
                stream,
                connection=connection,
                config=self.config,
                release=self._releaser(pool),
            )

    def _releaser(self, pool: _OriginPool) -> Callable[[ClientConnection], None]:
        def release(connection: ClientConnection) -> None:
            pool.release(connection, closing=self._closed)

        return release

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
        """Close idle connections; responses still being read close
        their connections when done."""
        self._closed = True
        for pool in self._pools.values():
            pool.close()
        self._pools.clear()

    async def __aenter__(self) -> HttpClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        with contextlib.suppress(Exception):
            await self.close()


async def connect_websocket(
    url: str,
    *,
    subprotocols: Sequence[str] = (),
    origin: str | None = None,
    headers: HeaderInput = None,
    config: ClientConfig | None = None,
    max_message: int = 1 << 20,
    close_timeout: float = 5.0,
) -> WebSocket:
    """Open a WebSocket to a ``ws://`` (or ``http://``) URL.

    The connection is dedicated, never pooled. Raises ``ConnectionError``
    if the server refuses the upgrade or answers it incorrectly.
    """
    config = config or ClientConfig()
    if url.lower().startswith("ws://"):
        url = "http://" + url[5:]
    endpoint, target = split_url(url)
    key, fields = client_request_headers(subprotocols, origin)
    for name, value in Headers(headers).items():
        fields.setdefault(name, value)
    fields.set("Host", endpoint.authority)
    connection = await ClientConnection.open(endpoint, config)
    try:
        head, _ = await connection.request("GET", target, fields, None)
        chosen = check_client_response(head.status, head.headers, key, subprotocols)
        return connection.switch_to_websocket(
            subprotocol=chosen, max_message=max_message, close_timeout=close_timeout
        )
    except BaseException:
        connection.close()
        raise


def _dumps(data: Any) -> bytes:
    return json.dumps(data, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
