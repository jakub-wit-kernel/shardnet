# SPDX-License-Identifier: Apache-2.0
"""Domain names: immutable label tuples with DNS comparison rules.

A :class:`Name` is always absolute; the root label is implied rather than
stored. Labels are raw bytes, because a label may legally hold any octet
(RFC 2181 section 11). Comparison and hashing use an ASCII-lowercased
copy of the labels (RFC 4343), while the original case is kept for
output, so ``WWW.Example.COM.`` equals ``www.example.com.`` but still
prints as written.

The length limits (63 octets per label, 255 per name in wire form) are
checked once, in the constructor, so every Name in the program is valid.
"""

from __future__ import annotations

import ipaddress
from collections.abc import Iterable, Iterator

from .errors import TextError

__all__ = ["MAX_LABEL_LENGTH", "MAX_NAME_LENGTH", "ROOT", "Name", "reverse_name"]

MAX_LABEL_LENGTH = 63
MAX_NAME_LENGTH = 255

# Characters that must be escaped with a backslash in presentation format
# because the zone file lexer gives them meaning.
_SPECIAL = frozenset(b'.\\"();@$')


def _escape_label(label: bytes) -> str:
    out: list[str] = []
    for byte in label:
        if byte in _SPECIAL:
            out.append("\\" + chr(byte))
        elif 0x21 <= byte <= 0x7E:
            out.append(chr(byte))
        else:
            out.append(f"\\{byte:03d}")
    return "".join(out)


def _split_text(text: str) -> tuple[list[bytes], bool]:
    """Unescape presentation text into labels; also report a final dot."""
    labels: list[bytes] = []
    current = bytearray()
    raw = text.encode("utf-8")
    i = 0
    absolute = False
    while i < len(raw):
        byte = raw[i]
        if byte == 0x5C:  # backslash
            if i + 1 >= len(raw):
                raise TextError(f"dangling escape in name {text!r}")
            digits = raw[i + 1 : i + 4]
            if digits[:1].isdigit():
                if len(digits) != 3 or not digits.isdigit():
                    raise TextError(f"\\DDD escape needs three digits in {text!r}")
                value = int(digits)
                if value > 255:
                    raise TextError(f"escape \\{value} out of range in {text!r}")
                current.append(value)
                i += 4
            else:
                current.append(raw[i + 1])
                i += 2
            continue
        if byte == 0x2E:  # dot
            if not current:
                if i == len(raw) - 1 and not labels:
                    absolute = True  # "." on its own is the root
                    break
                raise TextError(f"empty label in name {text!r}")
            labels.append(bytes(current))
            current.clear()
            if i == len(raw) - 1:
                absolute = True
        else:
            current.append(byte)
        i += 1
    if current:
        labels.append(bytes(current))
    return labels, absolute


class Name:
    """An absolute domain name (see the module docstring)."""

    __slots__ = ("_hash", "_key", "_labels")

    _labels: tuple[bytes, ...]
    _key: tuple[bytes, ...]
    _hash: int

    def __init__(self, labels: Iterable[bytes] = ()) -> None:
        labels = tuple(labels)
        length = 1
        for label in labels:
            if not label:
                raise TextError("empty label")
            if len(label) > MAX_LABEL_LENGTH:
                raise TextError(
                    f"label longer than {MAX_LABEL_LENGTH} octets: {label[:16]!r}..."
                )
            length += 1 + len(label)
        if length > MAX_NAME_LENGTH:
            raise TextError(f"name longer than {MAX_NAME_LENGTH} octets")
        self._labels = labels
        self._key = tuple(label.lower() for label in labels)
        self._hash = hash(self._key)

    @classmethod
    def from_text(cls, text: str, origin: Name | None = None) -> Name:
        """Parse presentation format, honouring ``\\.`` and ``\\DDD`` escapes.

        A name without a final dot is relative: it is appended to ``origin``
        when one is given, and otherwise taken as absolute. ``"@"`` stands
        for ``origin`` itself.
        """
        if not text:
            raise TextError("empty name")
        if text == "@" and origin is not None:
            return origin
        labels, absolute = _split_text(text)
        if not absolute and origin is not None:
            return cls(labels + list(origin._labels))
        return cls(labels)

    @property
    def labels(self) -> tuple[bytes, ...]:
        """The labels in their original case, leftmost first."""
        return self._labels

    @property
    def key(self) -> tuple[bytes, ...]:
        """The lowercased labels: what equality and hashing use."""
        return self._key

    @property
    def wire_length(self) -> int:
        """Length of the uncompressed wire form, including the root label."""
        return 1 + sum(1 + len(label) for label in self._labels)

    def is_root(self) -> bool:
        return not self._labels

    def is_wildcard(self) -> bool:
        """True for ``*.<anything>``, the owner form of RFC 4592 wildcards."""
        return bool(self._labels) and self._labels[0] == b"*"

    def parent(self) -> Name:
        """The name with its leftmost label removed."""
        if not self._labels:
            raise ValueError("the root has no parent")
        return Name(self._labels[1:])

    def prepend(self, label: bytes) -> Name:
        """``label.<self>``, e.g. the wildcard ``*.<self>``."""
        return Name((label, *self._labels))

    def concatenate(self, suffix: Name) -> Name:
        return Name(self._labels + suffix._labels)

    def is_subdomain(self, other: Name) -> bool:
        """True when ``self`` equals ``other`` or lies below it."""
        depth = len(other._key)
        if depth > len(self._key):
            return False
        return depth == 0 or self._key[-depth:] == other._key

    def relativize(self, origin: Name) -> Name:
        """The labels of ``self`` left of ``origin``, as a (relative) Name."""
        if not self.is_subdomain(origin):
            raise ValueError(f"{self} is not under {origin}")
        return Name(self._labels[: len(self._labels) - len(origin._labels)])

    def to_relative_text(self, origin: Name) -> str:
        """Zone-file text: ``@`` for the origin, relative names below it."""
        if self == origin:
            return "@"
        if self.is_subdomain(origin) and not origin.is_root():
            return self.relativize(origin).to_text(omit_final_dot=True)
        return self.to_text()

    def ancestors(self, stop: Name) -> Iterator[Name]:
        """``self`` and each parent down to and including ``stop``.

        ``self`` must be a subdomain of ``stop``. Used to walk from a query
        name up to the zone apex, closest name first.
        """
        if not self.is_subdomain(stop):
            raise ValueError(f"{self} is not under {stop}")
        for start in range(len(self._labels) - len(stop._labels) + 1):
            yield Name(self._labels[start:])

    def to_text(self, *, omit_final_dot: bool = False) -> str:
        if not self._labels:
            return "."
        text = ".".join(_escape_label(label) for label in self._labels)
        return text if omit_final_dot else text + "."

    def __str__(self) -> str:
        return self.to_text()

    def __repr__(self) -> str:
        return f"Name({self.to_text()!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Name):
            return NotImplemented
        return self._key == other._key

    def __hash__(self) -> int:
        return self._hash

    def __len__(self) -> int:
        return len(self._labels)

    def __iter__(self) -> Iterator[bytes]:
        return iter(self._labels)


ROOT = Name()


def reverse_name(address: str) -> Name:
    """The PTR owner for an IP address (``in-addr.arpa`` or ``ip6.arpa``)."""
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        raise TextError(f"not an IP address: {address!r}") from None
    return Name.from_text(ip.reverse_pointer + ".")
