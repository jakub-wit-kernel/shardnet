# SPDX-License-Identifier: Apache-2.0
"""Content-coding negotiation and response compression (gzip, deflate).

:func:`negotiate` picks a coding from ``Accept-Encoding`` honouring
q-values and ``*``. :func:`compression` is a middleware that compresses
textual responses: whole ``bytes`` bodies in one go, streamed bodies
chunk by chunk with a sync flush after each chunk so that streaming
(server-sent events, progress output) still reaches the client promptly.

"deflate" in HTTP means the zlib format (RFC 9110 8.4.1.2), not a raw
deflate stream.
"""

from __future__ import annotations

import sys
import zlib
from collections.abc import AsyncIterable, AsyncIterator, Iterable

from .headers import Headers, parse_list
from .message import Handler, Request, Response
from .middleware import Middleware, add_vary

__all__ = [
    "SUPPORTED",
    "ContentDecoder",
    "compression",
    "negotiate",
    "new_compressor",
]

SUPPORTED = ("gzip", "deflate")
_WBITS = {"gzip": 31, "deflate": 15}

DEFAULT_TYPES = (
    "text/",
    "application/json",
    "application/javascript",
    "application/xml",
    "application/xhtml+xml",
    "image/svg+xml",
    "+json",
    "+xml",
)


def _qvalue(params: list[str]) -> float:
    for param in params:
        name, _, value = param.partition("=")
        if name.strip() == "q":
            try:
                q = float(value)
            except ValueError:
                return 0.0
            return q if 0.0 <= q <= 1.0 else 0.0
    return 1.0


def negotiate(
    accept_encoding: str | None, offered: Iterable[str] = SUPPORTED
) -> str | None:
    """The best of ``offered`` codings the client accepts, or None.

    Ties keep the order of ``offered``. A missing header means the client
    takes anything, but compressing for it is opt-in, so None is
    returned then too.
    """
    if not accept_encoding:
        return None
    weights: dict[str, float] = {}
    for item in parse_list(accept_encoding):
        coding, *params = item.split(";")
        weights[coding.strip()] = _qvalue(params)
    wildcard = weights.get("*", 0.0)
    best: str | None = None
    best_q = 0.0
    for coding in offered:
        q = weights.get(coding, wildcard)
        if q > best_q:
            best, best_q = coding, q
    return best


def new_compressor(coding: str, level: int = 6) -> zlib._Compress:
    """A zlib compressor producing ``coding`` ("gzip" or "deflate")."""
    return zlib.compressobj(level, zlib.DEFLATED, _WBITS[coding])


class ContentDecoder:
    """Incremental gzip/deflate decoding with a bound on the output.

    The bound defends against decompression bombs: a few kilobytes of
    input can expand to gigabytes, so output is produced at most
    ``max_output`` bytes in total and exceeding it raises ValueError.
    """

    def __init__(self, coding: str, max_output: int) -> None:
        if coding not in _WBITS:
            raise ValueError(f"unsupported content coding {coding!r}")
        # deflate in the wild is sometimes raw; wbits 47 would autodetect
        # gzip/zlib only, so zlib format is required, as RFC 9110 says.
        self._decoder = zlib.decompressobj(_WBITS[coding])
        self._remaining = max_output

    def decode(self, data: bytes) -> bytes:
        try:
            out = self._decoder.decompress(data, self._remaining + 1)
        except zlib.error as e:
            raise ValueError(f"corrupt compressed body: {e}") from None
        self._take(len(out))
        if self._decoder.unconsumed_tail:
            # More output is pending than the bound allows.
            raise ValueError("decompressed body exceeds its limit")
        return out

    def flush(self) -> bytes:
        try:
            out = self._decoder.flush()
        except zlib.error as e:
            raise ValueError(f"corrupt compressed body: {e}") from None
        self._take(len(out))
        if not self._decoder.eof:
            raise ValueError("compressed body is truncated")
        return out

    def _take(self, size: int) -> None:
        self._remaining -= size
        if self._remaining < 0:
            raise ValueError("decompressed body exceeds its limit")


def _compressible(content_type: str | None, types: tuple[str, ...]) -> bool:
    if not content_type:
        return False
    media = content_type.split(";")[0].strip().lower()
    return any(
        media.startswith(t) if t.endswith("/") else media == t or media.endswith(t)
        for t in types
    )


def _known_length(headers: Headers) -> int:
    """A streamed body's declared Content-Length, or a huge number if unknown."""
    value = headers.get("content-length")
    if value is not None and value.isdigit():
        return int(value)
    return sys.maxsize


async def _compress_stream(
    stream: AsyncIterable[bytes], coding: str, level: int
) -> AsyncIterator[bytes]:
    compressor = new_compressor(coding, level)
    async for chunk in stream:
        out = compressor.compress(chunk) + compressor.flush(zlib.Z_SYNC_FLUSH)
        if out:
            yield out
    yield compressor.flush(zlib.Z_FINISH)


def compression(
    *,
    min_size: int = 512,
    level: int = 6,
    types: Iterable[str] = DEFAULT_TYPES,
) -> Middleware:
    """Compress responses whose type is in ``types`` for clients that
    accept gzip or deflate.

    Bodies smaller than ``min_size`` are left alone (the header overhead
    would outweigh the gain), as are responses that already have a
    Content-Encoding, partial content, bodyless statuses and anything
    marked ``Cache-Control: no-transform``. A strong ETag is weakened
    because the compressed bytes are a different representation.
    """
    type_list = tuple(t.lower() for t in types)

    async def mw(request: Request, call_next: Handler) -> Response:
        response = await call_next(request)
        headers = response.headers
        status = response.status
        if (
            status < 200
            or status in (204, 206, 304)
            or "content-encoding" in headers
            or "no-transform" in headers.get_list("cache-control")
            or not _compressible(headers.get("content-type"), type_list)
        ):
            return response
        add_vary(headers, "Accept-Encoding")
        coding = negotiate(request.headers.get("accept-encoding"))
        if coding is None:
            return response
        if response.stream is None:
            if len(response.body) < min_size:
                return response
            compressor = new_compressor(coding, level)
            response.body = compressor.compress(response.body) + compressor.flush()
        else:
            if _known_length(headers) < min_size:
                return response
            response.stream = _compress_stream(response.stream, coding, level)
            headers.remove("Content-Length")
        headers.set("Content-Encoding", coding)
        etag = headers.get("etag")
        if etag and not etag.startswith("W/"):
            headers.set("ETag", "W/" + etag)
        return response

    return mw
