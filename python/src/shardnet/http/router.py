# SPDX-License-Identifier: Apache-2.0
"""Request routing by path pattern and method.

Patterns are paths with typed placeholders::

    /users/{id:int}          one segment of digits, converted to int
    /users/{name}            one non-empty segment (``str`` is the default)
    /files/{path:path}       the rest of the path, slashes included
    /items/{key:uuid}        a UUID, converted to uuid.UUID

Patterns are matched against the *raw* (still percent-encoded) path, and
captured values are decoded afterwards, so an encoded slash (``%2F``)
stays inside a single segment instead of splitting it. Literal patterns
are found with one dict lookup; patterns with placeholders are tried in
registration order.

The router is itself a :data:`~.message.Handler`. For a path that
matches but has no handler for the method it answers 405 with an
``Allow`` header; HEAD falls back to the GET handler (the server drops
the body); OPTIONS without a handler answers 204 with ``Allow``.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote, unquote

from .errors import HttpError
from .message import Handler, Request, Response

__all__ = ["Route", "Router"]

STANDARD_METHODS = frozenset(
    {"GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "CONNECT", "TRACE"}
)


@dataclass(frozen=True)
class _Converter:
    regex: str
    to_python: Callable[[str], Any]
    to_url: Callable[[Any], str]


def _quote_segment(value: Any) -> str:
    return quote(str(value), safe="")


_CONVERTERS: dict[str, _Converter] = {
    "str": _Converter(r"[^/]+", lambda s: unquote(s, errors="replace"), _quote_segment),
    "int": _Converter(r"-?[0-9]{1,18}", int, str),
    "uuid": _Converter(
        r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        uuid.UUID,
        str,
    ),
    "path": _Converter(
        r".*",
        lambda s: unquote(s, errors="replace"),
        lambda v: quote(str(v), safe="/"),
    ),
}

_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)(?::([a-z]+))?\}")
_SAFE_LITERAL = "/:@!$&'()*+,;=-._~"


@dataclass
class Route:
    """One path pattern and its handlers by method."""

    pattern: str
    name: str | None = None
    handlers: dict[str, Handler] = field(default_factory=dict)
    _regex: re.Pattern[str] | None = None
    _params: list[tuple[str, _Converter]] = field(default_factory=list)

    def __post_init__(self) -> None:
        if not self.pattern.startswith("/"):
            raise ValueError(f"pattern must start with '/': {self.pattern!r}")
        parts: list[str] = []
        pos = 0
        names: set[str] = set()
        for match in _PLACEHOLDER.finditer(self.pattern):
            parts.append(
                re.escape(quote(self.pattern[pos : match.start()], _SAFE_LITERAL))
            )
            name, kind = match.group(1), match.group(2) or "str"
            converter = _CONVERTERS.get(kind)
            if converter is None:
                raise ValueError(
                    f"unknown placeholder type {kind!r} in {self.pattern!r}"
                )
            if name in names:
                raise ValueError(f"duplicate placeholder {name!r} in {self.pattern!r}")
            if kind == "path" and match.end() != len(self.pattern):
                raise ValueError("a {name:path} placeholder must come last")
            names.add(name)
            self._params.append((name, converter))
            parts.append(f"(?P<{name}>{converter.regex})")
            pos = match.end()
        if self._params:
            parts.append(re.escape(quote(self.pattern[pos:], _SAFE_LITERAL)))
            self._regex = re.compile("".join(parts))
        elif "{" in self.pattern or "}" in self.pattern:
            raise ValueError(f"malformed placeholder in {self.pattern!r}")

    @property
    def literal(self) -> bool:
        return self._regex is None

    def match(self, raw_path: str) -> dict[str, Any] | None:
        """Converted parameters if ``raw_path`` matches, else None."""
        if self._regex is None:
            return {} if raw_path == quote(self.pattern, _SAFE_LITERAL) else None
        m = self._regex.fullmatch(raw_path)
        if m is None:
            return None
        return {name: conv.to_python(m.group(name)) for name, conv in self._params}

    def build(self, **params: Any) -> str:
        """The path for ``params``; the inverse of :meth:`match`."""
        missing = {name for name, _ in self._params} - set(params)
        if missing:
            raise KeyError(f"missing parameters: {', '.join(sorted(missing))}")
        converters = dict(self._params)

        def fill(match: re.Match[str]) -> str:
            name = match.group(1)
            return converters[name].to_url(params[name])

        return _PLACEHOLDER.sub(fill, self.pattern)

    def allowed(self) -> list[str]:
        methods = set(self.handlers)
        if "GET" in methods:
            methods.add("HEAD")
        methods.add("OPTIONS")
        return sorted(methods)


class Router:
    """Dispatches requests to handlers by path pattern and method."""

    def __init__(self) -> None:
        self._literal: dict[str, Route] = {}
        self._dynamic: list[Route] = []
        self._named: dict[str, Route] = {}
        self._by_pattern: dict[str, Route] = {}
        self._methods: set[str] = set(STANDARD_METHODS)

    def add(
        self,
        methods: str | Iterable[str],
        pattern: str,
        handler: Handler,
        *,
        name: str | None = None,
    ) -> Route:
        """Register ``handler`` for ``methods`` on ``pattern``."""
        names = [methods] if isinstance(methods, str) else list(methods)
        route = self._route_for(pattern)
        for method in (name.upper() for name in names):
            if method in route.handlers:
                raise ValueError(f"{method} {pattern} is already routed")
            route.handlers[method] = handler
            self._methods.add(method)
        if name is not None:
            if self._named.get(name, route) is not route:
                raise ValueError(f"route name {name!r} is already used")
            route.name = name
            self._named[name] = route
        return route

    def route(
        self,
        pattern: str,
        methods: Iterable[str] = ("GET",),
        *,
        name: str | None = None,
    ) -> Callable[[Handler], Handler]:
        """Decorator form of :meth:`add`."""

        def register(handler: Handler) -> Handler:
            self.add(methods, pattern, handler, name=name)
            return handler

        return register

    def get(
        self, pattern: str, *, name: str | None = None
    ) -> Callable[[Handler], Handler]:
        return self.route(pattern, ("GET",), name=name)

    def post(
        self, pattern: str, *, name: str | None = None
    ) -> Callable[[Handler], Handler]:
        return self.route(pattern, ("POST",), name=name)

    def put(
        self, pattern: str, *, name: str | None = None
    ) -> Callable[[Handler], Handler]:
        return self.route(pattern, ("PUT",), name=name)

    def delete(
        self, pattern: str, *, name: str | None = None
    ) -> Callable[[Handler], Handler]:
        return self.route(pattern, ("DELETE",), name=name)

    def url_for(self, name: str, **params: Any) -> str:
        """The path of the route called ``name`` with ``params`` filled in."""
        try:
            route = self._named[name]
        except KeyError:
            raise KeyError(f"no route named {name!r}") from None
        return route.build(**params)

    def resolve(self, request: Request) -> tuple[Route, dict[str, Any]] | None:
        """The route matching the request path and its parameters."""
        route = self._literal.get(request.raw_path)
        if route is not None:
            return route, {}
        for route in self._dynamic:
            params = route.match(request.raw_path)
            if params is not None:
                return route, params
        return None

    async def __call__(self, request: Request) -> Response:
        if request.method not in self._methods:
            raise HttpError(501, f"method {request.method} is not implemented")
        found = self.resolve(request)
        if found is None:
            raise HttpError(404)
        route, params = found
        handler = route.handlers.get(request.method)
        if handler is None and request.method == "HEAD":
            handler = route.handlers.get("GET")
        if handler is None:
            allow = ", ".join(route.allowed())
            if request.method == "OPTIONS":
                return Response(b"", status=204, headers=[("Allow", allow)])
            raise HttpError(405, headers=[("Allow", allow)])
        request.path_params = params
        request.state["route"] = route
        return await handler(request)

    def _route_for(self, pattern: str) -> Route:
        route = self._by_pattern.get(pattern)
        if route is not None:
            return route
        route = self._by_pattern[pattern] = Route(pattern)
        if route.literal:
            self._literal[quote(pattern, _SAFE_LITERAL)] = route
        else:
            self._dynamic.append(route)
        return route
