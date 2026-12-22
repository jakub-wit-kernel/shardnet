# SPDX-License-Identifier: Apache-2.0
"""Serving files from a directory.

:class:`StaticFiles` is a handler. Mount it on a router with a trailing
``{path:path}`` placeholder, or use it as the whole application.

Path safety comes first: the request path is decoded segment by
segment, segments that are empty, ``.`` or ``..``, or contain NUL or a
backslash are refused, hidden (dot) files are not served unless asked
for, and the final resolved path must still lie inside the root, which
also stops symlinks that point outside it. Anything refused is a plain
404, so probing reveals nothing.

Files are streamed in chunks with an explicit Content-Length. Reads are
plain blocking reads of at most ``chunk_size`` bytes: for files served
from the page cache this is cheaper than a thread hop per chunk.
"""

from __future__ import annotations

import html
import mimetypes
import os
import stat
import time
from pathlib import Path
from typing import BinaryIO
from urllib.parse import quote

from .conditional import etag_for_stat, evaluate, if_range_holds, parse_range
from .dates import format_http_date
from .errors import HttpError
from .message import Request, Response

__all__ = ["FileStream", "StaticFiles", "guess_type"]

_TEXT_TYPES = ("text/", "application/javascript", "application/json", "image/svg+xml")


def guess_type(path: str) -> str:
    """Content-Type for ``path``, with a UTF-8 charset for text types."""
    media, _ = mimetypes.guess_type(path, strict=False)
    if media is None:
        return "application/octet-stream"
    if media.startswith(_TEXT_TYPES):
        return f"{media}; charset=utf-8"
    return media


class StaticFiles:
    """A handler serving the files under ``root``."""

    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        index_files: tuple[str, ...] = ("index.html",),
        allow_hidden: bool = False,
        listing: bool = False,
        max_listing: int = 5000,
        cache_control: str | None = "public, max-age=60",
        chunk_size: int = 64 * 1024,
    ) -> None:
        self.root = Path(root).resolve(strict=True)
        if not self.root.is_dir():
            raise NotADirectoryError(str(self.root))
        self.index_files = index_files
        self.allow_hidden = allow_hidden
        self.listing = listing
        self.max_listing = max_listing
        self.cache_control = cache_control
        self.chunk_size = chunk_size

    async def __call__(self, request: Request) -> Response:
        if request.method not in ("GET", "HEAD"):
            raise HttpError(405, headers=[("Allow", "GET, HEAD")])
        raw = request.path_params.get("path")
        relative = request.path if raw is None else str(raw)
        target = self._resolve(relative)
        info = _stat(target)
        if stat.S_ISDIR(info.st_mode):
            return self._directory(request, target)
        if not stat.S_ISREG(info.st_mode):
            raise HttpError(404)
        return self._file(request, target, info)

    def _resolve(self, relative: str) -> Path:
        """Map a decoded URL path to a file system path inside the root."""
        segments = [s for s in relative.split("/") if s]
        for segment in segments:
            if segment in (".", "..") or "\x00" in segment or "\\" in segment:
                raise HttpError(404)
            if segment.startswith(".") and not self.allow_hidden:
                raise HttpError(404)
        candidate = self.root.joinpath(*segments)
        try:
            resolved = candidate.resolve(strict=True)
        except (OSError, RuntimeError):
            raise HttpError(404) from None
        if resolved != self.root and self.root not in resolved.parents:
            raise HttpError(404)
        return resolved

    def _directory(self, request: Request, directory: Path) -> Response:
        if not request.path.endswith("/"):
            # Relative links in an index page only work with the slash.
            location = request.raw_path + "/"
            if request.query_string:
                location += "?" + request.query_string
            return Response.redirect(location, status=301)
        for name in self.index_files:
            index = directory / name
            try:
                info = index.stat()
            except OSError:
                continue
            if stat.S_ISREG(info.st_mode):
                return self._file(request, index, info)
        if self.listing:
            return self._listing(request, directory)
        raise HttpError(404)

    def _listing(self, request: Request, directory: Path) -> Response:
        """An HTML index of ``directory``: folders first, then files.

        Names are escaped for HTML and percent-encoded in links, and at
        most ``max_listing`` entries are shown so a huge directory cannot
        produce an unbounded page.
        """
        entries: list[tuple[bool, str, int, float]] = []
        truncated = False
        try:
            with os.scandir(directory) as scan:
                for entry in scan:
                    if entry.name.startswith(".") and not self.allow_hidden:
                        continue
                    if len(entries) >= self.max_listing:
                        truncated = True
                        break
                    try:
                        info = entry.stat()
                    except OSError:
                        continue
                    is_dir = stat.S_ISDIR(info.st_mode)
                    entries.append((is_dir, entry.name, info.st_size, info.st_mtime))
        except PermissionError:
            raise HttpError(403) from None
        entries.sort(key=lambda e: (not e[0], e[1].lower()))
        title = html.escape(request.path)
        rows = []
        if request.path != "/":
            rows.append('<tr><td><a href="../">../</a></td><td></td><td></td></tr>')
        for is_dir, name, size, mtime in entries:
            label = name + ("/" if is_dir else "")
            href = quote(name) + ("/" if is_dir else "")
            when = time.strftime("%Y-%m-%d %H:%M", time.gmtime(mtime))
            rows.append(
                f'<tr><td><a href="{html.escape(href)}">{html.escape(label)}</a></td>'
                f"<td>{'-' if is_dir else size}</td><td>{when}</td></tr>"
            )
        if truncated:
            rows.append(
                f"<tr><td colspan=3>(first {self.max_listing} entries)</td></tr>"
            )
        page = (
            f"<!DOCTYPE html>\n<html><head><meta charset=utf-8>"
            f"<title>Index of {title}</title></head><body>"
            f"<h1>Index of {title}</h1><table>"
            "<tr><th>Name</th><th>Size</th><th>Modified (UTC)</th></tr>"
            + "".join(rows)
            + "</table></body></html>\n"
        )
        response = Response.html(page)
        response.headers.set("Cache-Control", "no-cache")
        return response

    def _file(self, request: Request, path: Path, info: os.stat_result) -> Response:
        validators = [
            ("ETag", etag_for_stat(info)),
            ("Last-Modified", format_http_date(info.st_mtime)),
        ]
        if self.cache_control:
            validators.append(("Cache-Control", self.cache_control))
        decided = evaluate(
            request.method,
            request.headers,
            etag=validators[0][1],
            last_modified=info.st_mtime,
        )
        if decided == 304:
            return Response(b"", status=304, headers=validators)
        if decided is not None:
            raise HttpError(decided)
        size = info.st_size
        span = None
        range_header = request.headers.get("range")
        if (
            range_header is not None
            and request.method == "GET"
            and if_range_holds(
                request.headers, etag=validators[0][1], last_modified=info.st_mtime
            )
        ):
            span = parse_range(range_header, size)
        first, last = span if span is not None else (0, size - 1)
        try:
            handle = path.open("rb")
        except PermissionError:
            raise HttpError(403) from None
        except OSError:
            raise HttpError(404) from None
        response = Response.streaming(
            FileStream(handle, first, last - first + 1, self.chunk_size),
            status=200 if span is None else 206,
            content_type=guess_type(path.name),
            headers=validators,
        )
        response.headers.set("Content-Length", str(last - first + 1))
        response.headers.set("Accept-Ranges", "bytes")
        response.headers.set("X-Content-Type-Options", "nosniff")
        if span is not None:
            response.headers.set("Content-Range", f"bytes {first}-{last}/{size}")
        return response


def _stat(path: Path) -> os.stat_result:
    try:
        return path.stat()
    except PermissionError:
        raise HttpError(403) from None
    except OSError:
        raise HttpError(404) from None


class FileStream:
    """An async byte stream over ``length`` bytes of an open file.

    It owns the file: iterating to the end or calling :meth:`aclose`
    closes it. A class rather than an async generator because a server
    that never starts the iteration (a HEAD request) must still be able
    to close the file, and a never-started generator would not run its
    ``finally``. A file that shrinks while being served ends the stream
    early, which the server turns into an aborted connection.
    """

    def __init__(self, handle: BinaryIO, offset: int, length: int, chunk_size: int):
        self._handle = handle
        self._remaining = length
        self._chunk_size = chunk_size
        handle.seek(offset)

    def __aiter__(self) -> FileStream:
        return self

    async def __anext__(self) -> bytes:
        if self._remaining > 0 and not self._handle.closed:
            chunk = self._handle.read(min(self._chunk_size, self._remaining))
            if chunk:
                self._remaining -= len(chunk)
                return chunk
        self._handle.close()
        raise StopAsyncIteration

    async def aclose(self) -> None:
        self._handle.close()
