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

import re
import time
import uuid
from collections.abc import Awaitable, Callable

from .message import Handler, Request, Response

__all__ = ["Middleware", "chain", "request_id", "timing"]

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
