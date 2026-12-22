# SPDX-License-Identifier: Apache-2.0
"""The reverse proxy: a :mod:`shardnet.http` handler that forwards requests.

For each request :class:`Proxy` takes the current
:class:`~.state.GatewayState` once (a reload swaps it for new requests
while this one finishes on the old one), matches a route and forwards
the request to an endpoint of the route's upstream.

Bodies stream in both directions. The request body is copied from the
server's :class:`~shardnet.http.flow.ByteStream` to the upstream socket
by an upload task that waits for the upstream to drain, so a slow
upstream pauses reading from the client. The response is handed back
to the server as a streamed body whose chunks are read from the
upstream connection's own ByteStream, so a slow client pauses reading
from the upstream. Neither direction ever holds a whole body.

Every resource a request holds (the upstream connection, the
endpoint's in-flight count, metrics) is released exactly once, either
when the response body ends or when the server closes it. A response
whose body the server never starts (the client vanished before the
head could be written) is reclaimed by a watchdog timer.

Failures map to status codes with a JSON error body: no route 404,
nothing available 503, connect failures and broken or invalid
upstream responses 502, timeouts 504.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections.abc import AsyncIterator, Callable, Iterable
from dataclasses import dataclass
from typing import Any

from shardnet.common.log import get_logger
from shardnet.http.errors import HttpError
from shardnet.http.flow import ByteStream
from shardnet.http.headers import Headers
from shardnet.http.httpd import ServerConfig
from shardnet.http.message import Request, Response
from shardnet.http.parser import Limits, ResponseHead
from shardnet.http.wire import (
    LAST_CHUNK,
    encode_chunk,
    encode_request_head,
    reason_phrase,
)

from .cidr import CidrSet
from .clientip import client_address
from .concurrency import LimitExceededError
from .config import ListenerConfig
from .endpoint import Endpoint
from .forwarding import (
    REQUEST_ID_HEADER,
    add_forwarding,
    add_via,
    request_id,
    strip_hop_by_hop,
)
from .metrics import NO_ROUTE, GatewayMetrics
from .paths import PathError, RequestPath, normalize
from .pool import ConnectionPool
from .ratelimit import retry_after
from .retry import Attempt, Failure, may_retry
from .state import GatewayState, Route
from .tunnel import Tunnel
from .upstream import (
    ConnectError,
    UpstreamConnection,
    UpstreamError,
    UpstreamProtocolError,
    UpstreamResetError,
)

__all__ = ["GatewayError", "Proxy", "error_response", "server_config"]

log = get_logger("gateway")
access_log = get_logger("gateway.access")


PIPELINE_BUFFER = 1024 * 1024
"""``max_pipelined`` for the gateway's listeners.

The HTTP server pauses reading once more than ``max_pipelined`` bytes
are buffered before a handler starts, and only resumes on the next
request head, not when the handler starts streaming the body. Body
bytes that arrive together with the head (up to one 256 KiB socket
read) must therefore fit, or a large upload stalls.
"""


def server_config(listener: ListenerConfig) -> ServerConfig:
    """HTTP server settings for one of the gateway's listeners.

    Bodies are unlimited at the server level: each route enforces its
    own ``max_body`` while streaming.
    """
    return ServerConfig(
        limits=Limits(max_body=None, max_header_bytes=listener.max_header_bytes),
        idle_timeout=listener.idle_timeout,
        header_timeout=listener.header_timeout,
        body_timeout=listener.body_timeout,
        write_timeout=listener.write_timeout,
        max_requests=listener.max_requests,
        max_pipelined=PIPELINE_BUFFER,
        server_name=None,
    )


class GatewayError(Exception):
    """A request the gateway answers itself, with ``status`` and a reason."""

    def __init__(
        self, status: int, detail: str, headers: Iterable[tuple[str, str]] = ()
    ) -> None:
        super().__init__(f"{status} {detail}")
        self.status = status
        self.detail = detail
        self.headers = list(headers)


class _AttemptFailedError(Exception):
    """One upstream attempt failed in a way a retry might fix."""

    def __init__(self, failure: Failure, error: GatewayError) -> None:
        super().__init__(error.detail)
        self.failure = failure
        self.error = error


class _ClientBodyError(Exception):
    """Reading the request body from the client failed."""

    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status


class _BodyAbortedError(ConnectionAbortedError):
    """The upstream response body broke after its head was sent.

    A ConnectionError, so the server closes the client connection
    without logging a traceback: the client sees a truncated body.
    """


def error_response(
    status: int, detail: str, rid: str, headers: Iterable[tuple[str, str]] = ()
) -> Response:
    """The JSON error body the gateway sends for its own errors."""
    response = Response.json(
        {
            "error": {
                "status": status,
                "reason": reason_phrase(status),
                "detail": detail,
                "request_id": rid,
            }
        },
        status=status,
    )
    response.headers.set("Cache-Control", "no-store")
    for name, value in headers:
        response.headers.add(name, value)
    return response


class _Scope:
    """Request-wide bookkeeping, finished exactly once."""

    def __init__(
        self, metrics: GatewayMetrics | None, clock: Callable[[], float], rid: str
    ) -> None:
        self.metrics = metrics
        self.request_id = rid
        self.client_ip = ""
        self.clock = clock
        self.started = clock()
        self.route = NO_ROUTE
        self.upstream = NO_ROUTE
        self.status = 0
        self.cleanups: list[Callable[[], None]] = []
        self.request_line: str | None = None
        """Set when the access log is on; the line is written at finish."""
        self.done = False
        if metrics is not None:
            metrics.active_requests.inc()

    def finish(self) -> None:
        if self.done:
            return
        self.done = True
        for cleanup in reversed(self.cleanups):
            cleanup()
        elapsed = self.clock() - self.started
        if self.metrics is not None:
            self.metrics.active_requests.dec()
            self.metrics.observe(self.route, self.upstream, self.status, elapsed)
        if self.request_line is not None:
            # Written when the response body has been sent, so the time
            # and status cover the whole exchange, not just the head.
            access_log.info(
                '%s "%s" %d route=%s upstream=%s %.1fms id=%s',
                self.client_ip or "-",
                self.request_line,
                self.status,
                self.route,
                self.upstream,
                elapsed * 1000,
                self.request_id,
            )


class _ClientBody:
    """The request body as an iterator, bounded by the route's limit."""

    def __init__(self, stream: ByteStream, limit: int, attempt: Attempt) -> None:
        self._stream = stream
        self._limit = limit
        self._attempt = attempt
        self._seen = 0

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self._chunks()

    async def _chunks(self) -> AsyncIterator[bytes]:
        while True:
            try:
                chunk = await self._stream.read()
            except HttpError as e:
                raise _ClientBodyError(e.status, e.detail) from None
            except ConnectionError:
                raise _ClientBodyError(400, "client went away mid-body") from None
            if not chunk:
                return
            self._attempt.body_started = True
            self._seen += len(chunk)
            if self._limit and self._seen > self._limit:
                raise _ClientBodyError(413, f"request body exceeds {self._limit} bytes")
            yield chunk


@dataclass(eq=False)
class _Call:
    """Everything one proxied request carries from attempt to attempt."""

    state: GatewayState
    route: Route
    request: Request
    target: str
    headers: Headers
    """Upstream request fields, without Host (that depends on the endpoint)."""
    attempt: Attempt
    body: _ClientBody | None
    chunked: bool
    hash_key: str | None
    scope: _Scope
    upgrade: bool = False
    """The client asked to switch protocols and the server can hand over."""


class _Exchange:
    """One request/response on an upstream connection, and its cleanup."""

    def __init__(
        self, conn: UpstreamConnection, pool: ConnectionPool, endpoint: Endpoint
    ) -> None:
        self.conn = conn
        self.pool = pool
        self.endpoint = endpoint
        self.upload: asyncio.Task[None] | None = None
        self.done = False

    async def send(self, call: _Call, headers: Headers) -> ResponseHead:
        """Write the request and wait for the response head."""
        conn = self.conn
        request = call.request
        conn.begin(request.method)
        conn.write(encode_request_head(request.method, call.target, headers))
        call.attempt.sent = True
        if call.body is not None:
            self.upload = asyncio.get_running_loop().create_task(
                self._send_body(call.body, call.chunked)
            )
        head = asyncio.ensure_future(conn.response_head())
        try:
            return await self._wait_head(head, call.route.config.response_timeout)
        finally:
            if not head.done():
                head.cancel()

    async def _wait_head(
        self, head: asyncio.Future[ResponseHead], limit: float
    ) -> ResponseHead:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + limit
        pending: set[asyncio.Future[Any]] = {head}
        if self.upload is not None:
            pending.add(self.upload)
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise TimeoutError
            done, _ = await asyncio.wait(
                pending, timeout=remaining, return_when=asyncio.FIRST_COMPLETED
            )
            if head in done:
                return head.result()
            if not done:
                raise TimeoutError
            # The upload ended first. A client-side failure ends the
            # exchange; an upstream-side one shows up on the head too.
            for task in done:
                pending.discard(task)
                exc = task.exception()
                if isinstance(exc, _ClientBodyError):
                    raise exc

    async def _send_body(self, body: _ClientBody, chunked: bool) -> None:
        conn = self.conn
        async for chunk in body:
            conn.write(encode_chunk(chunk) if chunked else chunk)
            await conn.drain()
        if chunked:
            conn.write(LAST_CHUNK)

    async def _stop_upload(self) -> bool:
        """Stop the upload if it is still running; True if it had completed."""
        upload = self.upload
        if upload is None:
            return True
        if not upload.done():
            upload.cancel()
            # Wait for it, so the server does not read the client body
            # while this task is still reading it.
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await upload
            return False
        return not upload.cancelled() and upload.exception() is None

    async def finish(self) -> None:
        """The response was read to its end: park the connection if possible."""
        if self.done:
            return
        self.done = True
        complete = await self._stop_upload()
        reusable = self.conn.finish() and complete
        self.pool.release(self.conn, reusable)
        self.endpoint.inflight -= 1

    def detach(self) -> UpstreamConnection:
        """Take the connection out of the pool's hands (it becomes a tunnel)."""
        self.done = True
        self.pool.detach(self.conn)
        return self.conn

    async def abort(self) -> None:
        """Something broke: drop the connection."""
        if self.done:
            return
        self.done = True
        await self._stop_upload()
        self.pool.discard(self.conn)
        self.endpoint.inflight -= 1


def _noop() -> None:
    return None


def _limit_key(route: Route, request: Request, client_ip: str) -> str:
    """The rate-limit key of a request under its route's policy.

    A request without the policy's header is limited by address, in a
    separate namespace so it cannot share a bucket with a header value.
    """
    kind, _, name = route.limit_key.partition(":")
    if kind == "route":
        return f"route:{route.name}"
    if kind == "header":
        value = request.headers.get(name)
        if value is not None:
            return f"header:{value}"
    return f"ip:{client_ip}"


def _admitted(client_ip: str, allow: CidrSet, deny: CidrSet) -> bool:
    """Deny wins; a non-empty allow list admits only its members."""
    if client_ip in deny:
        return False
    return not allow or client_ip in allow


class _ResponseBody:
    """The upstream response body, streamed to the client by the server."""

    def __init__(
        self,
        exchange: _Exchange,
        read_timeout: float,
        on_close: Callable[[], None],
    ) -> None:
        self._exchange = exchange
        self._body = exchange.conn.body
        self._read_timeout = read_timeout
        self._on_close = on_close
        self._closed = False
        # The server iterates right after writing the head; if it never
        # starts, the client is gone and nobody will close us.
        loop = asyncio.get_running_loop()
        self._watchdog: asyncio.TimerHandle | None = loop.call_later(
            read_timeout, self._abandoned
        )
        self._reaper: asyncio.Task[None] | None = None

    def __aiter__(self) -> _ResponseBody:
        return self

    async def __anext__(self) -> bytes:
        self._cancel_watchdog()
        try:
            async with asyncio.timeout(self._read_timeout):
                chunk = await self._body.read()
        except TimeoutError:
            await self._close(ok=False)
            raise _BodyAbortedError("upstream response body stalled") from None
        except UpstreamError as e:
            await self._close(ok=False)
            raise _BodyAbortedError(str(e)) from None
        if not chunk:
            await self._close(ok=True)
            raise StopAsyncIteration
        return chunk

    async def aclose(self) -> None:
        """Called by the server once it is done with the body, in all cases."""
        await self._close(ok=self._body.at_eof)

    async def discard(self) -> None:
        """Drop a response that will be retried instead of sent."""
        self._on_close = _noop
        await self._close(ok=False)

    async def _close(self, ok: bool) -> None:
        self._cancel_watchdog()
        if self._closed:
            return
        self._closed = True
        try:
            if ok:
                await self._exchange.finish()
            else:
                await self._exchange.abort()
        finally:
            self._on_close()

    def _cancel_watchdog(self) -> None:
        if self._watchdog is not None:
            self._watchdog.cancel()
            self._watchdog = None

    def _abandoned(self) -> None:
        self._watchdog = None
        self._reaper = asyncio.get_running_loop().create_task(self._close(ok=False))


class Proxy:
    """The gateway's request handler."""

    def __init__(
        self,
        state: Callable[[], GatewayState],
        *,
        metrics: GatewayMetrics | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._state = state
        self._metrics = metrics
        self._clock = clock

    async def __call__(self, request: Request) -> Response:
        state = self._state()
        rid = request_id(request.headers)
        scope = _Scope(self._metrics, self._clock, rid)
        if state.config.access_log:
            scope.request_line = f"{request.method} {request.target}"
        response: Response | None = None
        try:
            try:
                response = await self._route(state, request, scope)
            except GatewayError as e:
                response = error_response(e.status, e.detail, rid, e.headers)
            response.headers.set(REQUEST_ID_HEADER, rid)
            scope.status = response.status
            return response
        finally:
            if response is None:
                scope.status = 499  # the client went away while we waited
            if response is None or not isinstance(response.stream, _ResponseBody):
                scope.finish()

    async def _route(
        self, state: GatewayState, request: Request, scope: _Scope
    ) -> Response:
        peer = request.client[0] if request.client else None
        scope.client_ip = client_address(
            peer, request.headers.getall("x-forwarded-for"), state.trusted
        )
        if not _admitted(scope.client_ip, state.allow, state.deny):
            self._reject(scope, "access")
            raise GatewayError(403, "client address is not allowed")
        try:
            path = normalize(request.raw_path, request.query_string)
        except PathError as e:
            raise GatewayError(400, str(e)) from None
        route = state.routes.match(request.host, path, request.method, request.headers)
        if route is None:
            raise GatewayError(404, "no route matches this request")
        scope.route = route.name
        scope.upstream = route.upstream.name
        self._apply_policies(route, request, scope)
        if route.concurrency is not None:
            try:
                await route.concurrency.acquire()
            except LimitExceededError as e:
                self._reject(scope, "concurrency")
                detail = (
                    "route is at its concurrency limit"
                    if e.shed
                    else "timed out waiting for a free slot on this route"
                )
                raise GatewayError(503, detail, [("Retry-After", "1")]) from None
            scope.cleanups.append(route.concurrency.release)
        return await self._forward(state, route, request, path, scope)

    def _reject(self, scope: _Scope, reason: str) -> None:
        if self._metrics is not None:
            self._metrics.rejected.labels(scope.route, reason).inc()

    def _apply_policies(self, route: Route, request: Request, scope: _Scope) -> None:
        """Refuse the request if a route policy says so."""
        if not _admitted(scope.client_ip, route.allow, route.deny):
            self._reject(scope, "access")
            raise GatewayError(403, "client address is not allowed on this route")
        allowed = route.allowed_methods
        if allowed and request.method not in allowed:
            self._reject(scope, "method")
            raise GatewayError(
                405,
                f"method {request.method} is not allowed on this route",
                [("Allow", ", ".join(sorted(allowed)))],
            )
        limit = route.config.max_body
        declared = request.headers.get("content-length")
        if limit and declared is not None and int(declared) > limit:
            self._reject(scope, "body_size")
            raise GatewayError(413, f"request body exceeds {limit} bytes")
        if route.limiter is not None:
            key = _limit_key(route, request, scope.client_ip)
            wait = route.limiter.check(key, self._clock())
            if wait > 0:
                self._reject(scope, "rate_limit")
                raise GatewayError(
                    429, "rate limit exceeded", [("Retry-After", retry_after(wait))]
                )

    def _upstream_headers(
        self, state: GatewayState, request: Request, rid: str
    ) -> Headers:
        """Request fields for the upstream, except Host (set per attempt)."""
        peer = request.client[0] if request.client else None
        headers = strip_hop_by_hop(request.headers)
        headers.remove("Host")
        headers.remove("Expect")  # the server sent 100 Continue if needed
        add_forwarding(
            headers,
            peer=peer or "unknown",
            peer_trusted=peer is not None and peer in state.trusted,
            host=request.host,
        )
        add_via(headers, request.version, state.config.via)
        headers.set(REQUEST_ID_HEADER, rid)
        if "transfer-encoding" in request.headers:
            headers.set("Transfer-Encoding", "chunked")
        elif "content-length" in request.headers:
            headers.set("Content-Length", request.headers["content-length"])
        return headers

    def _host_header(self, route: Route, request: Request, ep: Endpoint) -> str:
        policy = route.config.host_header
        if policy == "rewrite" and route.config.host_rewrite:
            return route.config.host_rewrite
        if policy == "preserve" and request.host:
            return request.host
        return ep.host if ep.port == 80 else ep.key

    async def _forward(
        self,
        state: GatewayState,
        route: Route,
        request: Request,
        path: RequestPath,
        scope: _Scope,
    ) -> Response:
        cfg = route.config
        upstream = route.upstream
        chunked = "transfer-encoding" in request.headers
        length = int(request.headers.get("content-length") or 0)
        attempt = Attempt(request.method)
        replacement = None
        if cfg.strip_prefix:
            replacement = ""
        elif cfg.rewrite_prefix is not None:
            replacement = cfg.rewrite_prefix
        key = None
        if upstream.hash_key is not None:
            key = upstream.hash_key.extract(
                scope.client_ip, request.headers, request.cookies
            )
        call = _Call(
            state=state,
            route=route,
            request=request,
            target=path.target(route.match.strip_segments, replacement),
            headers=self._upstream_headers(state, request, scope.request_id),
            attempt=attempt,
            body=(
                _ClientBody(request.body, cfg.max_body, attempt)
                if chunked or length
                else None
            ),
            chunked=chunked,
            hash_key=key,
            scope=scope,
            upgrade=request.upgrade is not None
            and request.switch_protocols is not None,
        )
        if call.upgrade:
            # Hop-by-hop stripping removed these; an upgrade needs them back.
            call.headers.set("Connection", "upgrade")
            call.headers.set("Upgrade", request.headers.get("upgrade", ""))
        upstream.budget.record_request()
        tried: set[str] = set()
        retries = 0
        ep = upstream.pick(self._clock(), tried, key)
        if ep is None:
            raise GatewayError(
                503, f"upstream {upstream.name!r} has no available endpoint"
            )
        while True:
            tried.add(ep.key)
            outcome: Response | GatewayError
            try:
                outcome = await self._guarded_attempt(call, ep)
            except _AttemptFailedError as e:
                failure, outcome = e.failure, e.error
            else:
                if outcome.status not in cfg.retry_statuses:
                    return outcome
                failure = Failure.STATUS
            # Choose the next endpoint before giving this outcome up: if
            # the failure just ejected the last one, the client should
            # see what went wrong rather than "no available endpoint".
            following = None
            if self._may_retry(call, failure, retries):
                following = upstream.pick(self._clock(), tried, key)
            if following is None or not upstream.budget.try_retry():
                if isinstance(outcome, GatewayError):
                    raise outcome
                return outcome
            if isinstance(outcome, Response) and isinstance(
                outcome.stream, _ResponseBody
            ):
                await outcome.stream.discard()
            retries += 1
            if self._metrics is not None:
                self._metrics.retries.labels(route.name, upstream.name).inc()
            delay = route.backoff.delay(retries)
            if delay > 0:
                await asyncio.sleep(delay)
            ep = following

    async def _guarded_attempt(self, call: _Call, ep: Endpoint) -> Response:
        """One attempt, admitted and judged by the upstream's circuit breaker.

        Failures before a response head and 5xx responses count against
        the breaker; a request that ends without an outcome (the client
        went away) gives its ticket back.
        """
        upstream = call.route.upstream
        breaker = upstream.breaker
        if breaker is None:
            return await self._attempt(call, ep)
        ticket = breaker.acquire()
        if ticket is None:
            self._reject(call.scope, "circuit_open")
            raise GatewayError(
                503,
                f"circuit breaker for upstream {upstream.name!r} is open",
                [("Retry-After", retry_after(breaker.retry_after()))],
            )
        try:
            response = await self._attempt(call, ep)
        except _AttemptFailedError:
            breaker.record(ticket, success=False)
            raise
        except BaseException:
            breaker.release(ticket)
            raise
        breaker.record(ticket, success=response.status < 500)
        return response

    def _may_retry(self, call: _Call, failure: Failure, retries: int) -> bool:
        """Whether the route and the request allow another attempt.

        The retry budget is consulted separately, and last, so that
        budget is only spent on retries that actually happen.
        """
        return retries < call.route.config.retries and may_retry(call.attempt, failure)

    async def _attempt(self, call: _Call, ep: Endpoint) -> Response:
        route, request = call.route, call.request
        upstream = route.upstream
        name = upstream.name
        pool = call.state.pools[ep.key]
        ep.requests += 1
        ep.inflight += 1
        try:
            conn, reused = await pool.acquire(route.config.connect_timeout)
        except ConnectError as e:
            ep.inflight -= 1
            ep.failures += 1
            upstream.outlier.connect_failure(ep, self._clock())
            log.info("upstream %s endpoint %s: %s", name, ep.key, e)
            status = 504 if e.timed_out else 502
            what = "timed out connecting to" if e.timed_out else "could not connect to"
            raise _AttemptFailedError(
                Failure.CONNECT, GatewayError(status, f"{what} upstream {name!r}")
            ) from None
        exchange = _Exchange(conn, pool, ep)
        headers = Headers([("Host", self._host_header(route, request, ep))])
        for field_name, value in call.headers.items():
            headers.add(field_name, value)
        sent_at = self._clock()
        try:
            head = await exchange.send(call, headers)
        except BaseException as exc:
            await exchange.abort()
            raise self._attempt_error(exc, call, ep, reused) from None
        if head.status == 101:
            if call.upgrade:
                return await self._tunnel(call, exchange, head)
            await exchange.abort()
            raise GatewayError(502, f"upstream {name!r} switched protocols unasked")
        now = self._clock()
        if self._metrics is not None:
            self._metrics.upstream_latency.labels(name).observe(now - sent_at)
        if head.status >= 500:
            ep.failures += 1
            upstream.outlier.server_error(ep, now)
        else:
            upstream.outlier.success(ep)
        stream = _ResponseBody(exchange, route.config.read_timeout, call.scope.finish)
        return Response.streaming(
            stream,
            status=head.status,
            headers=self._response_headers(call.state, request, head),
        )

    async def _tunnel(
        self, call: _Call, exchange: _Exchange, head: ResponseHead
    ) -> Response:
        """Answer 101 to the client and copy bytes until either side is done."""
        request = call.request
        switch = request.switch_protocols
        if switch is None:  # checked when the call was built
            raise RuntimeError("the client connection cannot switch protocols")
        headers = strip_hop_by_hop(head.headers)
        headers.set("Connection", "Upgrade")
        headers.set("Upgrade", head.headers.get("upgrade") or request.upgrade or "")
        add_via(headers, head.version, call.state.config.via)
        headers.set(REQUEST_ID_HEADER, call.scope.request_id)
        endpoint = exchange.endpoint
        tunnel = Tunnel(exchange.detach(), call.route.config.tunnel_idle_timeout)
        try:
            switch(headers, tunnel.attach)
        except BaseException:
            await tunnel.close()
            endpoint.inflight -= 1
            raise
        if self._metrics is not None:
            self._metrics.active_tunnels.inc()
        try:
            await tunnel.wait()
        finally:
            endpoint.inflight -= 1
            if self._metrics is not None:
                self._metrics.active_tunnels.dec()
        # The server ignores this: the connection no longer speaks HTTP.
        return Response(b"", status=101)

    def _attempt_error(
        self, exc: BaseException, call: _Call, ep: Endpoint, reused: bool
    ) -> BaseException:
        """Map an exception from an attempt to what the proxy raises."""
        route = call.route
        name = route.upstream.name
        if isinstance(exc, _ClientBodyError):
            if exc.status == 413:
                self._reject(call.scope, "body_size")
            return GatewayError(exc.status, str(exc))
        if isinstance(exc, TimeoutError):
            failure = Failure.TIMEOUT
            error = GatewayError(
                504,
                f"upstream {name!r} did not answer within "
                f"{route.config.response_timeout:g}s",
            )
        elif isinstance(exc, UpstreamProtocolError):
            failure = Failure.RESET
            error = GatewayError(502, f"upstream {name!r} sent an invalid response")
        elif isinstance(exc, UpstreamResetError):
            failure = Failure.RESET
            error = GatewayError(502, f"upstream {name!r} closed the connection")
        else:
            return exc
        log.info("upstream %s endpoint %s: %s", name, ep.key, error.detail)
        if not (reused and failure is Failure.RESET):
            # A parked connection the upstream closed is a race, not a fault.
            ep.failures += 1
            route.upstream.outlier.server_error(ep, self._clock())
        return _AttemptFailedError(failure, error)

    def _response_headers(
        self, state: GatewayState, request: Request, head: ResponseHead
    ) -> Headers:
        headers = strip_hop_by_hop(head.headers)
        add_via(headers, head.version, state.config.via)
        if head.content_length is not None:
            headers.set("Content-Length", str(head.content_length))
        elif request.method == "HEAD" and "content-length" in head.headers:
            headers.set("Content-Length", head.headers["content-length"])
        return headers
