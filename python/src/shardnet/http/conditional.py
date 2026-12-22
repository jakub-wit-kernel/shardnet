# SPDX-License-Identifier: Apache-2.0
"""Conditional requests (RFC 9110 section 13): validators and preconditions.

Any handler that knows an ETag or a modification time for its resource
can call :func:`evaluate` and answer 304 Not Modified or 412
Precondition Failed instead of producing the body. The preconditions
are evaluated in the order the RFC prescribes, so If-None-Match wins
over If-Modified-Since and If-Match over If-Unmodified-Since.
"""

from __future__ import annotations

import os

from .dates import parse_http_date
from .headers import Headers

__all__ = ["etag_for_stat", "etag_matches", "evaluate"]


def etag_for_stat(info: os.stat_result) -> str:
    """A strong ETag from a file's size and nanosecond mtime."""
    return f'"{info.st_size:x}-{info.st_mtime_ns:x}"'


def _opaque(tag: str) -> str:
    return tag[2:] if tag.startswith("W/") else tag


def etag_matches(header: str, etag: str, *, weak: bool) -> bool:
    """Whether the If-Match / If-None-Match list ``header`` matches ``etag``.

    Weak comparison ignores the ``W/`` prefix (If-None-Match); strong
    comparison never matches a weak tag (If-Match, If-Range).
    """
    if header.strip() == "*":
        return True
    for candidate in (c.strip() for c in header.split(",")):
        if not candidate:
            continue
        if weak:
            if _opaque(candidate) == _opaque(etag):
                return True
        elif (
            not candidate.startswith("W/")
            and candidate == etag
            and not etag.startswith("W/")
        ):
            return True
    return False


def evaluate(
    method: str,
    headers: Headers,
    *,
    etag: str | None = None,
    last_modified: float | None = None,
) -> int | None:
    """304 or 412 if a precondition decides the response, else None.

    ``last_modified`` is compared at one-second resolution, the precision
    of HTTP dates.
    """
    modified = None if last_modified is None else int(last_modified)
    if_match = headers.get("if-match")
    if if_match is not None:
        if etag is None or not etag_matches(if_match, etag, weak=False):
            return 412
    elif modified is not None:
        since = _date(headers.get("if-unmodified-since"))
        if since is not None and modified > since:
            return 412
    safe = method in ("GET", "HEAD")
    if_none_match = headers.get("if-none-match")
    if if_none_match is not None:
        if etag is not None and etag_matches(if_none_match, etag, weak=True):
            return 304 if safe else 412
    elif safe and modified is not None:
        since = _date(headers.get("if-modified-since"))
        if since is not None and modified <= since:
            return 304
    return None


def _date(value: str | None) -> float | None:
    return None if value is None else parse_http_date(value)
