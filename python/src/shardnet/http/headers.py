# SPDX-License-Identifier: Apache-2.0
"""A case-insensitive, order-preserving multi-map of HTTP header fields.

HTTP allows a field to repeat (``Set-Cookie``, ``Via``) and its order is
significant, so a plain dict is not enough. :class:`Headers` keeps the
fields as a list of ``(name, value)`` pairs in arrival order, with the
names as the peer spelled them, plus a lower-cased index for lookups.
Values are ``str`` decoded as Latin-1, which round-trips every byte the
parser accepts.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from typing import TypeAlias, Union, overload

__all__ = ["HeaderInput", "Headers", "parse_list"]

HeaderInput: TypeAlias = Union[
    "Headers", Mapping[str, str], Iterable[tuple[str, str]], None
]
"""Anything :class:`Headers` can be built from."""


class Headers:
    """Ordered multi-map of header fields with case-insensitive names."""

    __slots__ = ("_items",)

    def __init__(self, items: HeaderInput = None) -> None:
        self._items: list[tuple[str, str]] = []
        if items is None:
            return
        if isinstance(items, Headers):
            self._items = list(items._items)
        elif isinstance(items, Mapping):
            self._items = [(str(k), str(v)) for k, v in items.items()]
        else:
            self._items = [(str(k), str(v)) for k, v in items]

    @overload
    def get(self, name: str) -> str | None: ...
    @overload
    def get(self, name: str, default: str) -> str: ...
    def get(self, name: str, default: str | None = None) -> str | None:
        """The first value of ``name``, or ``default``."""
        key = name.lower()
        for k, v in self._items:
            if k.lower() == key:
                return v
        return default

    def getall(self, name: str) -> list[str]:
        """Every value of ``name`` in arrival order."""
        key = name.lower()
        return [v for k, v in self._items if k.lower() == key]

    def get_list(self, name: str) -> list[str]:
        """Comma-separated list values of every ``name`` field, lower-cased.

        ``Connection: keep-alive, Upgrade`` and a second ``Connection:
        close`` give ``["keep-alive", "upgrade", "close"]``.
        """
        out: list[str] = []
        for value in self.getall(name):
            out.extend(parse_list(value))
        return out

    def has_token(self, name: str, token: str) -> bool:
        """Whether the list-valued field ``name`` contains ``token``."""
        return token.lower() in self.get_list(name)

    def add(self, name: str, value: str) -> None:
        """Append a field, keeping any existing ones with the same name."""
        self._items.append((name, value))

    def set(self, name: str, value: str) -> None:
        """Replace every ``name`` field with a single one."""
        self.remove(name)
        self._items.append((name, value))

    def setdefault(self, name: str, value: str) -> str:
        """Add ``name: value`` unless the field is present; return its value."""
        current = self.get(name)
        if current is None:
            self._items.append((name, value))
            return value
        return current

    def remove(self, name: str) -> None:
        """Delete every ``name`` field (no error if absent)."""
        key = name.lower()
        self._items = [(k, v) for k, v in self._items if k.lower() != key]

    def items(self) -> list[tuple[str, str]]:
        """All fields as ``(name, value)`` pairs, in order."""
        return list(self._items)

    def copy(self) -> Headers:
        return Headers(self)

    def encode(self) -> bytes:
        """Wire form: one ``Name: value\\r\\n`` line per field."""
        return b"".join(f"{k}: {v}\r\n".encode("latin-1") for k, v in self._items)

    def __getitem__(self, name: str) -> str:
        value = self.get(name)
        if value is None:
            raise KeyError(name)
        return value

    def __setitem__(self, name: str, value: str) -> None:
        self.set(name, value)

    def __delitem__(self, name: str) -> None:
        if name not in self:
            raise KeyError(name)
        self.remove(name)

    def __contains__(self, name: object) -> bool:
        return isinstance(name, str) and self.get(name) is not None

    def __iter__(self) -> Iterator[str]:
        return (k for k, _ in self._items)

    def __len__(self) -> int:
        return len(self._items)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Headers):
            return NotImplemented
        return [(k.lower(), v) for k, v in self._items] == [
            (k.lower(), v) for k, v in other._items
        ]

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"Headers({self._items!r})"


def parse_list(value: str) -> list[str]:
    """Split a comma-separated field value into lower-cased, non-empty items."""
    return [part.strip().lower() for part in value.split(",") if part.strip()]
