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
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable

from shardnet.common.log import get_logger

from .errors import HttpError
from .message import Handler, Request, Response

__all__ = ["Middleware", "access_log", "chain", "request_id", "timing"]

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
