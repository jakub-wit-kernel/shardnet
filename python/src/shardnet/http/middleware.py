# SPDX-License-Identifier: Apache-2.0
"""Middleware: functions that wrap a handler.

A middleware is ``async def mw(request, call_next) -> Response``. It may
inspect or change the request, decide not to call ``call_next`` at all
(a CORS preflight, say), and change the response on the way out.
:func:`chain` composes them around a handler, outermost first, so
``chain(app, request_id(), access_log())`` gives every access-log line
the id assigned by the outer layer.

Middleware factories here take their options as keyword arguments and
return the middleware, keeping configuration out of the hot path.
"""

from __future__ import annotations

import logging
import re
import time
import uuid
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable, Iterable

from shardnet.common.log import get_logger

from .errors import HttpError
from .headers import Headers
from .message import Handler, Request, Response

__all__ = [
    "Middleware",
    "access_log",
    "add_vary",
    "chain",
    "cors",
    "request_id",
    "timing",
]

Middleware = Callable[[Request, Handler], Awaitable[Response]]

_SAFE_ID = re.compile(r"[A-Za-z0-9._:\-]{1,128}")


def chain(handler: Handler, *middleware: Middleware) -> Handler:
    """Wrap ``handler`` in ``middleware``; the first one runs outermost."""
    wrapped = handler
    for mw in reversed(middleware):
        wrapped = _bind(mw, wrapped)
    return wrapped


def _bind(mw: Middleware, inner: Handler) -> Handler:
    async def call(request: Request) -> Response:
        return await mw(request, inner)

    return call


def request_id(
    header: str = "X-Request-ID",
    *,
    trust_incoming: bool = True,
    generate: Callable[[], str] = lambda: uuid.uuid4().hex,
) -> Middleware:
    """Tag each request with an id in ``request.state["request_id"]``
    and echo it in the response.

    A well-formed incoming id is kept when ``trust_incoming`` so one id
    follows a request through a chain of proxies. Malformed or oversized
    ones are replaced, since the id ends up in log lines.
    """

    async def mw(request: Request, call_next: Handler) -> Response:
        incoming = request.headers.get(header) if trust_incoming else None
        rid = incoming if incoming and _SAFE_ID.fullmatch(incoming) else generate()
        request.state["request_id"] = rid
        response = await call_next(request)
        response.headers.set(header, rid)
        return response

    return mw


def timing(metric: str = "app") -> Middleware:
    """Report handler time in a ``Server-Timing`` header (milliseconds).

    For streamed responses this is the time to produce the response
    object, not to send the whole stream.
    """

    async def mw(request: Request, call_next: Handler) -> Response:
        start = time.perf_counter()
        response = await call_next(request)
        elapsed = (time.perf_counter() - start) * 1000.0
        request.state["elapsed_ms"] = elapsed
        response.headers.add("Server-Timing", f"{metric};dur={elapsed:.2f}")
        return response

    return mw


def access_log(logger: logging.Logger | None = None) -> Middleware:
    """Log one line per request once its response is complete::

        127.0.0.1 "GET /x HTTP/1.1" 200 512 1.25ms rid=4f2c...

    Streamed bodies are counted as they are sent and logged when the
    stream ends, so the size and duration are those of the whole
    response. Errors raised by inner layers are logged with the status
    the server will turn them into, then re-raised.
    """
    log = logger or get_logger("http.access")

    def emit(request: Request, status: int, size: int | None, start: float) -> None:
        if not log.isEnabledFor(logging.INFO):
            return
        peer = request.client[0] if request.client else "-"
        major, minor = request.version
        version = f"HTTP/{major}.{minor}"
        elapsed = (time.perf_counter() - start) * 1000.0
        rid = request.state.get("request_id", "-")
        log.info(
            '%s "%s %s %s" %d %s %.2fms rid=%s',
            peer,
            request.method,
            request.target,
            version,
            status,
            "-" if size is None else size,
            elapsed,
            rid,
        )

    async def counted(
        stream: AsyncIterable[bytes], request: Request, status: int, start: float
    ) -> AsyncIterator[bytes]:
        size = 0
        try:
            async for chunk in stream:
                size += len(chunk)
                yield chunk
        finally:
            emit(request, status, size, start)

    async def mw(request: Request, call_next: Handler) -> Response:
        start = time.perf_counter()
        try:
            response = await call_next(request)
        except HttpError as e:
            emit(request, e.status, None, start)
            raise
        except Exception:
            emit(request, 500, None, start)
            raise
        if response.stream is None:
            emit(request, response.status, len(response.body), start)
        else:
            response.stream = counted(response.stream, request, response.status, start)
        return response

    return mw


def add_vary(headers: Headers, *names: str) -> None:
    """Add ``names`` to the Vary header, once each, keeping existing ones."""
    present = headers.get_list("vary")
    if "*" in present:
        return
    missing = [n for n in names if n.lower() not in present]
    if missing:
        headers.set("Vary", ", ".join([*headers.getall("vary"), *missing]))


def cors(
    *,
    allow_origins: Iterable[str] = ("*",),
    allow_methods: Iterable[str] = ("GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"),
    allow_headers: Iterable[str] = (),
    expose_headers: Iterable[str] = (),
    allow_credentials: bool = False,
    max_age: int | None = 600,
) -> Middleware:
    """Cross-Origin Resource Sharing, including preflight requests.

    ``allow_origins`` lists exact origins (``https://app.example``) or
    ``*``. With credentials allowed, a wildcard echoes the caller's origin
    instead, because browsers reject ``*`` on credentialed requests.
    ``allow_headers`` may be ``("*",)`` to accept any request header.
    A preflight asking for a method or header outside the policy gets
    403 without CORS headers, which the browser reports as a failure.
    """
    origins = {o.rstrip("/") for o in allow_origins}
    any_origin = "*" in origins
    methods = sorted({m.upper() for m in allow_methods})
    header_names = {h.lower() for h in allow_headers}
    any_header = "*" in header_names
    exposed = ", ".join(expose_headers)

    def allowed_origin(origin: str) -> str | None:
        if any_origin:
            return origin if allow_credentials else "*"
        return origin if origin in origins else None

    def decorate(headers: Headers, value: str) -> None:
        headers.set("Access-Control-Allow-Origin", value)
        if allow_credentials:
            headers.set("Access-Control-Allow-Credentials", "true")
        if value != "*":
            add_vary(headers, "Origin")

    def preflight(request: Request, origin: str) -> Response:
        method = (request.headers.get("access-control-request-method") or "").upper()
        wanted = request.headers.get_list("access-control-request-headers")
        value = allowed_origin(origin)
        refused = value is None or method not in methods
        if not any_header and any(h not in header_names for h in wanted):
            refused = True
        if refused or value is None:
            response = Response(b"CORS preflight rejected\n", status=403)
            add_vary(response.headers, "Origin")
            return response
        response = Response(b"", status=204)
        decorate(response.headers, value)
        response.headers.set("Access-Control-Allow-Methods", ", ".join(methods))
        if wanted:
            response.headers.set("Access-Control-Allow-Headers", ", ".join(wanted))
        if max_age is not None:
            response.headers.set("Access-Control-Max-Age", str(max_age))
        add_vary(
            response.headers,
            "Access-Control-Request-Method",
            "Access-Control-Request-Headers",
        )
        return response

    async def mw(request: Request, call_next: Handler) -> Response:
        origin = request.headers.get("origin")
        if not origin:
            return await call_next(request)
        if (
            request.method == "OPTIONS"
            and "access-control-request-method" in request.headers
        ):
            return preflight(request, origin)
        response = await call_next(request)
        value = allowed_origin(origin)
        if value is None:
            add_vary(response.headers, "Origin")
            return response
        decorate(response.headers, value)
        if exposed:
            response.headers.set("Access-Control-Expose-Headers", exposed)
        return response

    return mw
