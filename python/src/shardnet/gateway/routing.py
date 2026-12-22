# SPDX-License-Identifier: Apache-2.0
"""The ordered route table: which route a request belongs to.

A route matches on any combination of host (exact, or a ``*.`` wildcard
for any subdomain), path (a segment-wise prefix or an exact path),
method and header fields. The table is ordered and the first matching
route wins, so precedence is explicit in the config file rather than
derived from how specific a pattern looks; :meth:`RouteTable.match` is
a linear scan, which for the tens of routes a gateway carries costs
less than building and maintaining an index.

The table is generic over what a route *is*: this module only decides
which entry matches, the proxy attaches upstreams and policies.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Generic, TypeVar

from shardnet.http.headers import Headers

from .cidr import parse_ip
from .paths import RequestPath, normalize, prefix_segments

__all__ = ["HostPattern", "Match", "RouteTable", "request_host"]

T = TypeVar("T")

_LABEL = re.compile(r"[a-z0-9_]([a-z0-9_-]{0,61}[a-z0-9_])?")


def request_host(value: str) -> str:
    """The host of a Host value: lower-cased, without port or final dot."""
    value = value.strip().lower()
    if value.startswith("["):
        end = value.find("]")
        return value[1:end] if end > 0 else value
    if value.count(":") == 1:
        value = value.partition(":")[0]
    return value.rstrip(".")


@dataclass(frozen=True, slots=True)
class HostPattern:
    """An exact host name or ``*.example.com`` (any subdomain, not the apex)."""

    text: str

    @classmethod
    def parse(cls, text: str) -> HostPattern:
        host = text.strip().lower().rstrip(".")
        name = host[2:] if host.startswith("*.") else host
        labels_ok = bool(name) and all(
            _LABEL.fullmatch(label) for label in name.split(".")
        )
        if not labels_ok and (host.startswith("*.") or parse_ip(name) is None):
            raise ValueError(f"invalid host pattern {text!r}")
        return cls(host)

    @property
    def wildcard(self) -> bool:
        return self.text.startswith("*.")

    def matches(self, host: str) -> bool:
        if self.wildcard:
            return host.endswith(self.text[1:])
        return host == self.text


@dataclass(frozen=True, slots=True)
class Match:
    """The conditions a request must meet; an empty field matches anything."""

    hosts: tuple[HostPattern, ...] = ()
    prefix: tuple[str, ...] | None = None
    exact: str | None = None
    methods: frozenset[str] = frozenset()
    headers: tuple[tuple[str, str | None], ...] = ()
    """``(name, value)`` pairs; a value of None only requires presence."""

    @classmethod
    def build(
        cls,
        *,
        hosts: Sequence[str] = (),
        path_prefix: str | None = None,
        path: str | None = None,
        methods: Sequence[str] = (),
        headers: dict[str, str] | None = None,
    ) -> Match:
        """A matcher from config values; raises ``ValueError`` if malformed.

        A header value of ``"*"`` matches any value of a present field.
        """
        if path_prefix is not None and path is not None:
            raise ValueError("set either path_prefix or path, not both")
        exact = None
        if path is not None:
            exact = normalize(path).path
            if exact != path:
                raise ValueError(f"exact path {path!r} is not normalised")
        return cls(
            hosts=tuple(HostPattern.parse(h) for h in hosts),
            prefix=prefix_segments(path_prefix) if path_prefix is not None else None,
            exact=exact,
            methods=frozenset(m.upper() for m in methods),
            headers=tuple(
                (name.lower(), None if value == "*" else value)
                for name, value in (headers or {}).items()
            ),
        )

    def matches(
        self, host: str, path: RequestPath, method: str, headers: Headers
    ) -> bool:
        """Whether a request with this (normalised) host and path matches."""
        if self.hosts and not any(p.matches(host) for p in self.hosts):
            return False
        if self.prefix is not None and not path.matches_prefix(self.prefix):
            return False
        if self.exact is not None and path.path != self.exact:
            return False
        if self.methods and method not in self.methods:
            return False
        for name, want in self.headers:
            values = headers.getall(name)
            if not values or (want is not None and want not in values):
                return False
        return True

    @property
    def strip_segments(self) -> int:
        """How many leading segments prefix rewriting replaces."""
        if self.prefix is not None:
            return len(self.prefix)
        if self.exact is not None:
            return len(normalize(self.exact).raw)
        return 0


class RouteTable(Generic[T]):
    """Routes in precedence order; the first match wins."""

    def __init__(self, entries: Sequence[tuple[Match, T]]) -> None:
        self._entries = list(entries)

    def match(
        self, host: str, path: RequestPath, method: str, headers: Headers
    ) -> T | None:
        bare = request_host(host)
        for matcher, route in self._entries:
            if matcher.matches(bare, path, method, headers):
                return route
        return None

    def __len__(self) -> int:
        return len(self._entries)

    def __iter__(self) -> Iterator[T]:
        return (route for _, route in self._entries)
