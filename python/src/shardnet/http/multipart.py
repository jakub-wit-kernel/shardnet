# SPDX-License-Identifier: Apache-2.0
"""Incremental ``multipart/form-data`` parsing (RFC 7578) with limits.

:class:`MultipartParser` is sans-IO like the HTTP parser: feed it body
chunks as they arrive and it returns the parts completed so far. The
delimiter may straddle chunk boundaries, so the parser only releases
body bytes that cannot be the start of a delimiter and keeps a tail
shorter than the delimiter.

Every part is held in memory, so the number of parts, the size of each
part's header block and the size of text fields and files are all
bounded by :class:`MultipartLimits`; exceeding one is a 413 (sizes) or
400 (malformed input).
"""

from __future__ import annotations

import enum
import re
from collections.abc import AsyncIterable
from dataclasses import dataclass, field

from .errors import HttpError
from .forms import MultiDict, parse_header_params
from .headers import Headers

__all__ = [
    "MultipartForm",
    "MultipartLimits",
    "MultipartParser",
    "Part",
    "boundary_of",
    "parse_multipart",
]

_BOUNDARY = re.compile(r"[0-9A-Za-z'()+_,\-./:=? ]{0,69}[0-9A-Za-z'()+_,\-./:=?]")


@dataclass(frozen=True)
class MultipartLimits:
    max_parts: int = 128
    max_header_bytes: int = 8 * 1024
    """Per part, and also the most preamble skipped before the first part."""
    max_field_size: int = 64 * 1024
    """A part without a filename (a text field)."""
    max_file_size: int = 16 * 1024 * 1024


@dataclass
class Part:
    """One form field or uploaded file."""

    name: str
    filename: str | None
    content_type: str
    headers: Headers
    data: bytes = b""

    @property
    def is_file(self) -> bool:
        return self.filename is not None

    def text(self) -> str:
        """The data decoded with the part's charset (UTF-8 by default)."""
        charset = parse_header_params(self.headers.get("content-type") or "")[1].get(
            "charset", "utf-8"
        )
        try:
            return self.data.decode(charset)
        except (LookupError, UnicodeDecodeError):
            raise HttpError(400, f"field {self.name!r} is not valid text") from None


@dataclass
class MultipartForm:
    """Text fields by name and uploaded files by name."""

    fields: MultiDict[str] = field(default_factory=MultiDict)
    files: MultiDict[Part] = field(default_factory=MultiDict)


def boundary_of(content_type: str) -> str:
    """The boundary of a multipart Content-Type; 400 if absent or invalid."""
    media, params = parse_header_params(content_type)
    if not media.startswith("multipart/"):
        raise HttpError(415, "expected a multipart body")
    boundary = params.get("boundary", "")
    if not _BOUNDARY.fullmatch(boundary):
        raise HttpError(400, "missing or invalid multipart boundary")
    return boundary


class _State(enum.Enum):
    PREAMBLE = enum.auto()
    AFTER_DELIMITER = enum.auto()
    HEADERS = enum.auto()
    BODY = enum.auto()
    DONE = enum.auto()


class MultipartParser:
    """Splits a multipart body into :class:`Part` objects, incrementally."""

    def __init__(self, boundary: str, limits: MultipartLimits | None = None) -> None:
        self.limits = limits or MultipartLimits()
        self._delimiter = b"\r\n--" + boundary.encode("ascii")
        # A virtual CRLF lets the first delimiter match like the others.
        self._buf = bytearray(b"\r\n")
        self._state = _State.PREAMBLE
        self._part: Part | None = None
        self._data = bytearray()
        self._count = 0
        self._skipped = 0

    @property
    def done(self) -> bool:
        return self._state is _State.DONE

    def feed(self, data: bytes) -> list[Part]:
        """Add body bytes; return the parts completed by them."""
        if self._state is _State.DONE:
            return []  # the epilogue is ignored
        self._buf += data
        parts: list[Part] = []
        while self._step(parts):
            pass
        return parts

    def close(self) -> None:
        """Assert the body ended with the closing delimiter."""
        if self._state is not _State.DONE:
            raise HttpError(400, "multipart body is truncated")

    def _step(self, parts: list[Part]) -> bool:
        """Advance one state; False when more input is needed."""
        state = self._state
        if state is _State.PREAMBLE:
            return self._skip_preamble()
        if state is _State.AFTER_DELIMITER:
            return self._after_delimiter()
        if state is _State.HEADERS:
            return self._headers()
        if state is _State.BODY:
            return self._body(parts)
        return False

    def _skip_preamble(self) -> bool:
        index = self._buf.find(self._delimiter)
        if index < 0:
            keep = len(self._delimiter) - 1
            drop = max(0, len(self._buf) - keep)
            self._skipped += drop
            del self._buf[:drop]
            if self._skipped > self.limits.max_header_bytes:
                raise HttpError(400, "no multipart boundary found")
            return False
        del self._buf[: index + len(self._delimiter)]
        self._state = _State.AFTER_DELIMITER
        return True

    def _after_delimiter(self) -> bool:
        if len(self._buf) < 2:
            return False
        if self._buf[:2] == b"--":
            self._state = _State.DONE
            self._buf.clear()
            return False
        # RFC 2046 allows linear whitespace between a delimiter and CRLF.
        end = self._buf.find(b"\r\n")
        if end < 0:
            if len(self._buf) > 256 or self._buf.strip(b" \t"):
                raise HttpError(400, "malformed multipart delimiter line")
            return False
        if self._buf[:end].strip(b" \t"):
            raise HttpError(400, "malformed multipart delimiter line")
        del self._buf[: end + 2]
        self._count += 1
        if self._count > self.limits.max_parts:
            raise HttpError(413, f"more than {self.limits.max_parts} parts")
        self._state = _State.HEADERS
        return True

    def _headers(self) -> bool:
        if self._buf.startswith(b"\r\n"):
            end = 0
        else:
            end = self._buf.find(b"\r\n\r\n")
            if end < 0:
                if len(self._buf) > self.limits.max_header_bytes:
                    raise HttpError(413, "multipart part headers too large")
                return False
            end += 2
        if end > self.limits.max_header_bytes:
            raise HttpError(413, "multipart part headers too large")
        block = bytes(self._buf[:end])
        del self._buf[: end + 2]
        self._part = _new_part(block)
        self._data.clear()
        self._state = _State.BODY
        return True

    def _body(self, parts: list[Part]) -> bool:
        part = self._part
        if part is None:
            raise RuntimeError("multipart body without a part")
        index = self._buf.find(self._delimiter)
        if index < 0:
            safe = len(self._buf) - (len(self._delimiter) - 1)
            if safe > 0:
                self._append(part, self._buf[:safe])
                del self._buf[:safe]
            return False
        self._append(part, self._buf[:index])
        del self._buf[: index + len(self._delimiter)]
        part.data = bytes(self._data)
        self._data.clear()
        parts.append(part)
        self._part = None
        self._state = _State.AFTER_DELIMITER
        return True

    def _append(self, part: Part, data: bytearray) -> None:
        limit = (
            self.limits.max_file_size if part.is_file else self.limits.max_field_size
        )
        if len(self._data) + len(data) > limit:
            kind = "file" if part.is_file else "field"
            raise HttpError(413, f"{kind} {part.name!r} exceeds {limit} bytes")
        self._data += data


def _new_part(block: bytes) -> Part:
    headers = Headers()
    for line in block.split(b"\r\n"):
        if not line:
            continue
        name, colon, value = line.partition(b":")
        if not colon or not name or name != name.strip():
            raise HttpError(400, "malformed multipart part header")
        headers.add(name.decode("latin-1"), value.strip().decode("utf-8", "replace"))
    disposition, params = parse_header_params(headers.get("content-disposition") or "")
    if disposition != "form-data" or "name" not in params:
        raise HttpError(400, "multipart part without a form-data name")
    return Part(
        name=params["name"],
        filename=params.get("filename"),
        content_type=(headers.get("content-type") or "text/plain").strip(),
        headers=headers,
    )


async def parse_multipart(
    chunks: AsyncIterable[bytes],
    content_type: str,
    limits: MultipartLimits | None = None,
) -> MultipartForm:
    """Parse a whole multipart body from ``chunks`` into fields and files."""
    parser = MultipartParser(boundary_of(content_type), limits)
    form = MultipartForm()
    async for chunk in chunks:
        for part in parser.feed(chunk):
            if part.is_file:
                form.files.add(part.name, part)
            else:
                form.fields.add(part.name, part.text())
    parser.close()
    return form
