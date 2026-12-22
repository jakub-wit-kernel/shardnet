# SPDX-License-Identifier: Apache-2.0
"""Request path normalisation, prefix matching and rewriting.

Routes and access decisions look at the path, so the path the gateway
matches must be the path the upstream serves. :func:`normalize`
resolves ``.`` and ``..`` segments (also percent-encoded ones) the way
RFC 3986 5.2.4 does, and the *normalised* path is what gets forwarded,
so ``/public/../admin`` cannot reach a route it does not match.

Matching works on decoded segments while forwarding keeps each
segment's original percent-encoding: decoding and re-encoding would
change bytes the upstream may care about. Encoded slashes, backslashes
and NUL are refused, because an upstream that decodes them would see a
different segment structure from the one that was matched.

Prefixes match whole segments: ``/api`` matches ``/api`` and
``/api/x`` but not ``/apix``. Because a prefix covers whole segments,
stripping or replacing it is a matter of dropping leading segments.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import unquote

__all__ = ["PathError", "RequestPath", "normalize", "prefix_segments"]

_FORBIDDEN = ("/", "\\", "\x00")


class PathError(ValueError):
    """A request path the gateway refuses to route (answered with 400)."""


@dataclass(frozen=True, slots=True)
class RequestPath:
    """A normalised path as raw and decoded segments, plus the query."""

    raw: tuple[str, ...]
    decoded: tuple[str, ...]
    query: str = ""

    @property
    def path(self) -> str:
        """The decoded path, for display and exact matching."""
        return "/" + "/".join(self.decoded)

    def matches_prefix(self, prefix: tuple[str, ...]) -> bool:
        return self.decoded[: len(prefix)] == prefix

    def target(self, strip: int = 0, replacement: str | None = None) -> str:
        """The request target to send upstream.

        ``strip`` leading segments are replaced by ``replacement`` (a
        path such as ``/v2``; None keeps the path as it is).
        """
        if replacement is None:
            path = "/" + "/".join(self.raw)
        else:
            base = replacement.rstrip("/")
            rest = self.raw[strip:]
            path = base + "/" + "/".join(rest) if rest else base or "/"
        return f"{path}?{self.query}" if self.query else path


def normalize(raw_path: str, query: str = "") -> RequestPath:
    """Normalise an origin-form path such as ``/a/./b/../c%20d``."""
    if not raw_path.startswith("/"):
        raise PathError("request path must start with '/'")
    raw: list[str] = []
    decoded: list[str] = []
    segments = raw_path[1:].split("/")
    last = len(segments) - 1
    for i, segment in enumerate(segments):
        try:
            text = unquote(segment, errors="strict") if "%" in segment else segment
        except UnicodeDecodeError:
            raise PathError("request path is not valid UTF-8") from None
        if any(c in text for c in _FORBIDDEN):
            raise PathError("encoded '/', '\\' or NUL in the request path")
        if text in (".", ".."):
            if text == ".." and raw:
                raw.pop()
                decoded.pop()
            if i == last:
                # "/a/b/.." names the directory "/a/", keep its slash.
                raw.append("")
                decoded.append("")
            continue
        raw.append(segment)
        decoded.append(text)
    return RequestPath(tuple(raw), tuple(decoded), query)


def prefix_segments(prefix: str) -> tuple[str, ...]:
    """The segments a configured prefix matches; ``/`` matches everything."""
    if not prefix.startswith("/"):
        raise ValueError(f"path prefix {prefix!r} must start with '/'")
    stripped = prefix.strip("/")
    return tuple(stripped.split("/")) if stripped else ()
