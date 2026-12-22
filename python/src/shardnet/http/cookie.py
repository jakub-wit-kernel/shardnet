# SPDX-License-Identifier: Apache-2.0
"""Cookie parsing (``Cookie``) and formatting (``Set-Cookie``), RFC 6265.

Parsing is lenient, as browsers are: malformed pairs are skipped rather
than failing the request, and the first occurrence of a name wins
(browsers send the most specific path first). The number of cookies
taken from one header is bounded.

Formatting is strict: names must be tokens and values cookie-octets, so
an attribute can never be smuggled in through a value.
"""

from __future__ import annotations

import re
from datetime import datetime

from .dates import format_http_date

__all__ = ["delete_cookie_header", "format_set_cookie", "parse_cookie_header"]

_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
# cookie-octet: printable ASCII except space, DQUOTE, comma, semicolon, backslash.
_COOKIE_VALUE = re.compile(r'"?[\x21\x23-\x2b\x2d-\x3a\x3c-\x5b\x5d-\x7e]*"?')
_ATTRIBUTE = re.compile(r"[\x20-\x3a\x3c-\x7e]*")
_SAME_SITE = {"strict": "Strict", "lax": "Lax", "none": "None"}


def parse_cookie_header(value: str, *, max_cookies: int = 64) -> dict[str, str]:
    """``a=1; b="two"`` -> ``{"a": "1", "b": "two"}``."""
    cookies: dict[str, str] = {}
    for item in value.split(";"):
        name, eq, raw = item.partition("=")
        name = name.strip()
        if not eq or not _TOKEN.fullmatch(name):
            continue
        raw = raw.strip()
        if not _COOKIE_VALUE.fullmatch(raw):
            continue
        if len(raw) >= 2 and raw[0] == raw[-1] == '"':
            raw = raw[1:-1]
        cookies.setdefault(name, raw)
        if len(cookies) >= max_cookies:
            break
    return cookies


def format_set_cookie(
    name: str,
    value: str,
    *,
    max_age: int | None = None,
    expires: datetime | float | None = None,
    path: str | None = "/",
    domain: str | None = None,
    secure: bool = False,
    httponly: bool = True,
    samesite: str | None = "Lax",
    partitioned: bool = False,
) -> str:
    """A ``Set-Cookie`` field value; ``ValueError`` for unsafe input.

    Defaults are the safe ones (HttpOnly, SameSite=Lax, Path=/).
    ``SameSite=None`` requires ``secure``, as browsers do.
    """
    if not _TOKEN.fullmatch(name):
        raise ValueError(f"invalid cookie name {name!r}")
    if not _COOKIE_VALUE.fullmatch(value):
        raise ValueError(f"invalid characters in cookie {name!r}")
    parts = [f"{name}={value}"]
    if max_age is not None:
        parts.append(f"Max-Age={int(max_age)}")
    if expires is not None:
        stamp = expires.timestamp() if isinstance(expires, datetime) else expires
        parts.append(f"Expires={format_http_date(stamp)}")
    for label, attribute in (("Domain", domain), ("Path", path)):
        if attribute is not None:
            if not attribute or not _ATTRIBUTE.fullmatch(attribute):
                raise ValueError(f"invalid cookie {label} {attribute!r}")
            parts.append(f"{label}={attribute}")
    if samesite is not None:
        canonical = _SAME_SITE.get(samesite.lower())
        if canonical is None:
            raise ValueError(f"invalid SameSite {samesite!r}")
        if canonical == "None" and not secure:
            raise ValueError("SameSite=None requires Secure")
        parts.append(f"SameSite={canonical}")
    if secure:
        parts.append("Secure")
    if httponly:
        parts.append("HttpOnly")
    if partitioned:
        if not secure:
            raise ValueError("Partitioned requires Secure")
        parts.append("Partitioned")
    return "; ".join(parts)


def delete_cookie_header(
    name: str, *, path: str | None = "/", domain: str | None = None
) -> str:
    """A ``Set-Cookie`` value that makes the browser drop ``name``.

    Path and domain must match the ones the cookie was set with.
    """
    return format_set_cookie(
        name, "", max_age=0, expires=0, path=path, domain=domain, samesite=None
    )
