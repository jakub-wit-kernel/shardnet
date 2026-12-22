# SPDX-License-Identifier: Apache-2.0
"""Conditional and range requests (RFC 9110 sections 13 and 14).

Any handler that knows an ETag or a modification time for its resource
can call :func:`evaluate` and answer 304 Not Modified or 412
Precondition Failed instead of producing the body. The preconditions
are evaluated in the order the RFC prescribes, so If-None-Match wins
over If-Modified-Since and If-Match over If-Unmodified-Since.

Only single byte ranges are served. A request for several ranges is
answered with the whole representation, which RFC 9110 allows and which
avoids multipart/byteranges responses that amplify small requests into
large ones.
"""

from __future__ import annotations

import os
import re

from .dates import parse_http_date
from .errors import HttpError
from .headers import Headers

__all__ = ["etag_for_stat", "etag_matches", "evaluate", "if_range_holds", "parse_range"]

_RANGE = re.compile(r"bytes=\s*(\d*)\s*-\s*(\d*)\s*")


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


def if_range_holds(
    headers: Headers, *, etag: str | None, last_modified: float | None
) -> bool:
    """Whether a Range header may be honoured given If-Range.

    If-Range carries either an ETag (strong comparison) or a date (exact
    match); anything else means the client's copy is stale, so the full
    representation is sent instead of a range.
    """
    value = headers.get("if-range")
    if value is None:
        return True
    value = value.strip()
    if value.startswith(('"', "W/")):
        return etag is not None and etag_matches(value, etag, weak=False)
    date = parse_http_date(value)
    return date is not None and last_modified is not None and int(last_modified) == date


def parse_range(header: str, size: int) -> tuple[int, int] | None:
    """The single byte range ``(first, last)`` (inclusive) of ``header``.

    Returns None when the header should be ignored (bad syntax, another
    unit, several ranges). Raises 416 with ``Content-Range: bytes */size``
    when the range lies wholly outside the representation.
    """
    match = _RANGE.fullmatch(header.strip())
    if match is None:
        return None
    first_text, last_text = match.groups()
    if len(first_text) > 18 or len(last_text) > 18:
        return None
    if not first_text:
        if not last_text:
            return None
        suffix = int(last_text)
        if suffix == 0 or size == 0:
            raise _unsatisfiable(size)
        return max(0, size - suffix), size - 1
    first = int(first_text)
    last = int(last_text) if last_text else None
    if last is not None and last < first:
        return None
    if first >= size:
        raise _unsatisfiable(size)
    return first, size - 1 if last is None else min(last, size - 1)


def _unsatisfiable(size: int) -> HttpError:
    return HttpError(416, headers=[("Content-Range", f"bytes */{size}")])
