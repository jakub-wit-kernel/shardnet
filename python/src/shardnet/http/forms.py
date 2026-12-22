# SPDX-License-Identifier: Apache-2.0
"""Query strings, urlencoded forms and header parameters.

Both query strings and ``application/x-www-form-urlencoded`` bodies are
lists of name/value pairs in which a name may repeat
(``?tag=a&tag=b``), so they parse into a :class:`MultiDict`. The number
of fields is bounded because each costs memory and the client chooses
how many to send.
"""

from __future__ import annotations

import codecs
from collections.abc import Iterable, Iterator
from typing import Generic, TypeVar, overload
from urllib.parse import parse_qsl, unquote

from .errors import HttpError

__all__ = ["MultiDict", "parse_header_params", "parse_urlencoded"]

V = TypeVar("V")
D = TypeVar("D")


class MultiDict(Generic[V]):
    """An ordered mapping from names to one or more values."""

    __slots__ = ("_items",)

    def __init__(self, items: Iterable[tuple[str, V]] = ()) -> None:
        self._items: list[tuple[str, V]] = list(items)

    @overload
    def get(self, name: str) -> V | None: ...
    @overload
    def get(self, name: str, default: D) -> V | D: ...
    def get(self, name: str, default: object = None) -> object:
        """The first value for ``name``, or ``default``."""
        for key, value in self._items:
            if key == name:
                return value
        return default

    def getall(self, name: str) -> list[V]:
        return [value for key, value in self._items if key == name]

    def add(self, name: str, value: V) -> None:
        self._items.append((name, value))

    def items(self) -> list[tuple[str, V]]:
        return list(self._items)

    def keys(self) -> list[str]:
        """Distinct names in first-seen order."""
        return list(dict.fromkeys(key for key, _ in self._items))

    def to_dict(self) -> dict[str, V]:
        """One value per name (the first), for code that wants a dict."""
        out: dict[str, V] = {}
        for key, value in self._items:
            out.setdefault(key, value)
        return out

    def __getitem__(self, name: str) -> V:
        for key, value in self._items:
            if key == name:
                return value
        raise KeyError(name)

    def __contains__(self, name: object) -> bool:
        return any(key == name for key, _ in self._items)

    def __iter__(self) -> Iterator[str]:
        return iter(self.keys())

    def __len__(self) -> int:
        return len(self._items)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, MultiDict):
            return NotImplemented
        return self._items == other._items

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"MultiDict({self._items!r})"


def parse_urlencoded(
    text: str, *, max_fields: int = 1000, encoding: str = "utf-8"
) -> MultiDict[str]:
    """Parse ``a=1&b=2&a=3`` (``+`` is a space); 400 past ``max_fields``.

    Blank values are kept (``?flag=`` and ``?flag`` give ``""``), since
    their presence is often meaningful.
    """
    if not text:
        return MultiDict()
    try:
        pairs = parse_qsl(
            text,
            keep_blank_values=True,
            encoding=encoding,
            errors="replace",
            max_num_fields=max_fields,
        )
    except ValueError:
        raise HttpError(400, f"more than {max_fields} form fields") from None
    return MultiDict(pairs)


def parse_header_params(value: str) -> tuple[str, dict[str, str]]:
    """Split ``text/html; charset="utf-8"`` into the main value and params.

    Parameter names are lower-cased; quoted strings may contain ``;`` and
    backslash escapes. RFC 8187 extended values (``filename*=UTF-8''..``)
    are decoded and replace the plain parameter of the same name.
    """
    main, rest = _split_param(value)
    params: dict[str, str] = {}
    extended: dict[str, str] = {}
    while rest:
        item, rest = _split_param(rest)
        name, eq, raw = item.partition("=")
        name = name.strip().lower()
        if not eq or not name:
            continue
        raw = raw.strip()
        if name.endswith("*"):
            decoded = _decode_extended(raw)
            if decoded is not None:
                extended[name[:-1]] = decoded
            continue
        params[name] = _unquote(raw)
    params.update(extended)
    return main.strip().lower(), params


def _split_param(text: str) -> tuple[str, str]:
    """The text up to the first ``;`` outside a quoted string, and the rest."""
    quoted = escaped = False
    for i, ch in enumerate(text):
        if escaped:
            escaped = False
        elif ch == "\\" and quoted:
            escaped = True
        elif ch == '"':
            quoted = not quoted
        elif ch == ";" and not quoted:
            return text[:i], text[i + 1 :]
    return text, ""


def _unquote(raw: str) -> str:
    if len(raw) >= 2 and raw[0] == raw[-1] == '"':
        out: list[str] = []
        escaped = False
        for ch in raw[1:-1]:
            if escaped or ch != "\\":
                out.append(ch)
                escaped = False
            else:
                escaped = True
        return "".join(out)
    return raw


def _decode_extended(raw: str) -> str | None:
    charset, sep, rest = raw.partition("'")
    _, sep2, encoded = rest.partition("'")
    if not sep or not sep2:
        return None
    try:
        codecs.lookup(charset or "utf-8")
        return unquote(encoded, encoding=charset or "utf-8", errors="strict")
    except (LookupError, UnicodeDecodeError):
        return None
