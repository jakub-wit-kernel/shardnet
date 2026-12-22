# SPDX-License-Identifier: Apache-2.0
"""Typed rdata: one frozen dataclass per record type, plus an opaque fallback.

Each class converts between three forms: wire format (through
:class:`Reader` / :class:`Writer`), presentation tokens (from
:mod:`.text`) and a Python value with typed fields. Types are registered
by number; anything unregistered decodes as :class:`GenericRdata`, which
keeps the bytes untouched and prints them in the RFC 3597 ``\\# <len>
<hex>`` form. That form is also accepted on input for every type, known
or not, as RFC 3597 section 5 requires.

Decoders receive a reader bounded to exactly the rdata, and
:func:`decode_rdata` rejects leftover bytes, so a record whose rdata
length disagrees with its contents is malformed rather than misread.
"""

from __future__ import annotations

import binascii
import ipaddress
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import ClassVar, Self, TypeVar

from .constants import RRType, type_to_text
from .errors import TextError, WireError
from .name import Name
from .text import Token
from .wire import Reader, Writer

__all__ = [
    "AAAA",
    "A",
    "GenericRdata",
    "Rdata",
    "decode_rdata",
    "rdata_from_text",
    "rdata_type",
]


class Rdata:
    """Base class: subclasses are frozen dataclasses with typed fields."""

    __slots__ = ()

    rrtype: ClassVar[int] = 0

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        raise NotImplementedError

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        raise NotImplementedError

    def to_text(self, origin: Name | None = None) -> str:
        """Presentation form; names are relative to ``origin`` when given."""
        raise NotImplementedError

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        raise NotImplementedError

    def to_bytes(self) -> bytes:
        """Uncompressed wire form."""
        w = Writer()
        self.to_wire(w, compress=False)
        return w.getvalue()


_REGISTRY: dict[int, type[Rdata]] = {}

R = TypeVar("R", bound=type[Rdata])


def _register(rrtype: RRType) -> Callable[[R], R]:
    def wrap(cls: R) -> R:
        cls.rrtype = int(rrtype)
        _REGISTRY[int(rrtype)] = cls
        return cls

    return wrap


def rdata_type(rrtype: int) -> type[Rdata] | None:
    """The class registered for ``rrtype``, or None for opaque types."""
    return _REGISTRY.get(rrtype)


def _name_text(name: Name, origin: Name | None) -> str:
    return name.to_text() if origin is None else name.to_relative_text(origin)


def _parse_name(token: Token, origin: Name | None) -> Name:
    return Name.from_text(token.text, origin)


def _expect(tokens: Sequence[Token], count: int, rrtype: RRType) -> None:
    if len(tokens) != count:
        raise TextError(
            f"{rrtype.name} needs {count} field{'s' * (count != 1)}, got {len(tokens)}"
        )


@dataclass(frozen=True, slots=True)
class GenericRdata(Rdata):
    """Rdata of a type this package does not model, kept as raw bytes."""

    data: bytes

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.write(self.data)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        return cls(r.rest())

    def to_text(self, origin: Name | None = None) -> str:
        if not self.data:
            return "\\# 0"
        return f"\\# {len(self.data)} {self.data.hex()}"

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        if len(tokens) < 2 or tokens[0].text != "\\#":
            raise TextError("generic rdata must look like '\\# <length> <hex>'")
        if not tokens[1].text.isdigit():
            raise TextError(f"bad generic rdata length {tokens[1].text!r}")
        length = int(tokens[1].text)
        try:
            data = binascii.unhexlify("".join(t.text for t in tokens[2:]))
        except (binascii.Error, ValueError) as e:
            raise TextError(f"bad hex in generic rdata: {e}") from None
        if len(data) != length:
            raise TextError(
                f"generic rdata length {length} does not match {len(data)} bytes"
            )
        return cls(data)


@_register(RRType.A)
@dataclass(frozen=True, slots=True)
class A(Rdata):
    address: ipaddress.IPv4Address

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.write(self.address.packed)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        if r.remaining() != 4:
            raise WireError(f"A rdata must be 4 bytes, got {r.remaining()}")
        return cls(ipaddress.IPv4Address(r.read(4)))

    def to_text(self, origin: Name | None = None) -> str:
        return str(self.address)

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        _expect(tokens, 1, RRType.A)
        try:
            return cls(ipaddress.IPv4Address(tokens[0].text))
        except ValueError as e:
            raise TextError(str(e)) from None


@_register(RRType.AAAA)
@dataclass(frozen=True, slots=True)
class AAAA(Rdata):
    address: ipaddress.IPv6Address

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.write(self.address.packed)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        if r.remaining() != 16:
            raise WireError(f"AAAA rdata must be 16 bytes, got {r.remaining()}")
        return cls(ipaddress.IPv6Address(r.read(16)))

    def to_text(self, origin: Name | None = None) -> str:
        return str(self.address)

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        _expect(tokens, 1, RRType.AAAA)
        try:
            return cls(ipaddress.IPv6Address(tokens[0].text))
        except ValueError as e:
            raise TextError(str(e)) from None


def decode_rdata(rrtype: int, r: Reader) -> Rdata:
    """Decode exactly the bytes left in ``r`` as rdata of ``rrtype``."""
    cls = _REGISTRY.get(rrtype, GenericRdata)
    rdata = cls.from_wire(r)
    if r.remaining():
        raise WireError(
            f"{r.remaining()} trailing bytes in {type_to_text(rrtype)} rdata"
        )
    return rdata


def rdata_from_text(
    rrtype: int, tokens: Sequence[Token], origin: Name | None = None
) -> Rdata:
    """Parse rdata tokens, accepting the RFC 3597 generic form for any type."""
    if tokens and tokens[0].text == "\\#" and not tokens[0].quoted:
        generic = GenericRdata.from_text(tokens)
        if rrtype not in _REGISTRY:
            return generic
        try:
            return decode_rdata(rrtype, Reader(generic.data))
        except WireError as e:
            raise TextError(f"generic {type_to_text(rrtype)} rdata: {e}") from None
    cls = _REGISTRY.get(rrtype)
    if cls is None:
        raise TextError(
            f"type {type_to_text(rrtype)} needs rdata in '\\# <length> <hex>' form"
        )
    return cls.from_text(tokens, origin)
