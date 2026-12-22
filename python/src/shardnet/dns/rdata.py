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
from .text import Token, decode_string, parse_int, parse_ttl, quote_string
from .wire import Reader, Writer

__all__ = [
    "AAAA",
    "CAA",
    "CNAME",
    "MX",
    "NS",
    "OPT",
    "PTR",
    "SOA",
    "SRV",
    "TXT",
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


@dataclass(frozen=True, slots=True)
class _SingleName(Rdata):
    """Rdata that is one domain name (RFC 1035 types, so compressible)."""

    target: Name

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.name(self.target, compress=compress)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        return cls(r.name())

    def to_text(self, origin: Name | None = None) -> str:
        return _name_text(self.target, origin)

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        _expect(tokens, 1, RRType(cls.rrtype))
        return cls(_parse_name(tokens[0], origin))


@_register(RRType.NS)
@dataclass(frozen=True, slots=True)
class NS(_SingleName):
    pass


@_register(RRType.CNAME)
@dataclass(frozen=True, slots=True)
class CNAME(_SingleName):
    pass


@_register(RRType.PTR)
@dataclass(frozen=True, slots=True)
class PTR(_SingleName):
    pass


@_register(RRType.SOA)
@dataclass(frozen=True, slots=True)
class SOA(Rdata):
    mname: Name
    rname: Name
    serial: int
    refresh: int
    retry: int
    expire: int
    minimum: int

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.name(self.mname, compress=compress)
        w.name(self.rname, compress=compress)
        for value in (self.serial, self.refresh, self.retry, self.expire, self.minimum):
            w.u32(value)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        return cls(r.name(), r.name(), r.u32(), r.u32(), r.u32(), r.u32(), r.u32())

    def to_text(self, origin: Name | None = None) -> str:
        return (
            f"{_name_text(self.mname, origin)} {_name_text(self.rname, origin)} "
            f"{self.serial} {self.refresh} {self.retry} {self.expire} {self.minimum}"
        )

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        _expect(tokens, 7, RRType.SOA)
        return cls(
            _parse_name(tokens[0], origin),
            _parse_name(tokens[1], origin),
            parse_int(tokens[2], 32, "SOA serial"),
            *(parse_ttl(t) for t in tokens[3:7]),
        )


@_register(RRType.MX)
@dataclass(frozen=True, slots=True)
class MX(Rdata):
    preference: int
    exchange: Name

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.u16(self.preference)
        w.name(self.exchange, compress=compress)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        return cls(r.u16(), r.name())

    def to_text(self, origin: Name | None = None) -> str:
        return f"{self.preference} {_name_text(self.exchange, origin)}"

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        _expect(tokens, 2, RRType.MX)
        return cls(
            parse_int(tokens[0], 16, "MX preference"), _parse_name(tokens[1], origin)
        )


@_register(RRType.TXT)
@dataclass(frozen=True, slots=True)
class TXT(Rdata):
    """One or more character strings of up to 255 octets each."""

    strings: tuple[bytes, ...]

    def __post_init__(self) -> None:
        if not self.strings:
            raise TextError("TXT needs at least one string")
        for s in self.strings:
            if len(s) > 255:
                raise TextError("TXT strings are limited to 255 octets")

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        for s in self.strings:
            w.u8(len(s))
            w.write(s)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        strings: list[bytes] = []
        while r.remaining():
            strings.append(r.read(r.u8()))
        if not strings:
            raise WireError("empty TXT rdata")
        return cls(tuple(strings))

    def to_text(self, origin: Name | None = None) -> str:
        return " ".join(quote_string(s) for s in self.strings)

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        return cls(tuple(decode_string(t) for t in tokens))


@_register(RRType.SRV)
@dataclass(frozen=True, slots=True)
class SRV(Rdata):
    """RFC 2782 service location; the target is never compressed."""

    priority: int
    weight: int
    port: int
    target: Name

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.u16(self.priority)
        w.u16(self.weight)
        w.u16(self.port)
        w.name(self.target, compress=False)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        return cls(r.u16(), r.u16(), r.u16(), r.name())

    def to_text(self, origin: Name | None = None) -> str:
        return (
            f"{self.priority} {self.weight} {self.port} "
            f"{_name_text(self.target, origin)}"
        )

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        _expect(tokens, 4, RRType.SRV)
        return cls(
            parse_int(tokens[0], 16, "SRV priority"),
            parse_int(tokens[1], 16, "SRV weight"),
            parse_int(tokens[2], 16, "SRV port"),
            _parse_name(tokens[3], origin),
        )


def _check_caa_tag(tag: bytes, error: type[Exception]) -> None:
    if not 1 <= len(tag) <= 15 or not tag.isalnum() or not tag.isascii():
        raise error(f"CAA tag must be 1-15 ASCII letters or digits, got {tag!r}")


@_register(RRType.CAA)
@dataclass(frozen=True, slots=True)
class CAA(Rdata):
    """RFC 8659 certification authority authorization."""

    flags: int
    tag: bytes
    value: bytes

    @property
    def critical(self) -> bool:
        return bool(self.flags & 0x80)

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.u8(self.flags)
        w.u8(len(self.tag))
        w.write(self.tag)
        w.write(self.value)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        flags = r.u8()
        tag = r.read(r.u8())
        _check_caa_tag(tag, WireError)
        return cls(flags, tag, r.rest())

    def to_text(self, origin: Name | None = None) -> str:
        return f"{self.flags} {self.tag.decode('ascii')} {quote_string(self.value)}"

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        _expect(tokens, 3, RRType.CAA)
        tag = tokens[1].text.encode()
        _check_caa_tag(tag, TextError)
        return cls(parse_int(tokens[0], 8, "CAA flags"), tag, decode_string(tokens[2]))


@_register(RRType.OPT)
@dataclass(frozen=True, slots=True)
class OPT(Rdata):
    """EDNS0 options as ``(code, data)`` pairs (RFC 6891).

    The OPT pseudo-record's class and TTL fields hold the UDP payload size,
    extended RCODE, version and flags; :class:`~.message.Edns` owns those.
    OPT has no zone-file form, so its text form, ``code:hex`` pairs, is
    this package's own, chosen to round-trip.
    """

    options: tuple[tuple[int, bytes], ...] = ()

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        for code, data in self.options:
            w.u16(code)
            w.u16(len(data))
            w.write(data)

    @classmethod
    def from_wire(cls, r: Reader) -> Self:
        options: list[tuple[int, bytes]] = []
        while r.remaining():
            code = r.u16()
            options.append((code, r.read(r.u16())))
        return cls(tuple(options))

    def to_text(self, origin: Name | None = None) -> str:
        return " ".join(f"{code}:{data.hex()}" for code, data in self.options)

    @classmethod
    def from_text(cls, tokens: Sequence[Token], origin: Name | None = None) -> Self:
        options: list[tuple[int, bytes]] = []
        for token in tokens:
            code, sep, hexdata = token.text.partition(":")
            if not sep:
                raise TextError(f"EDNS option must be code:hex, got {token.text!r}")
            try:
                data = bytes.fromhex(hexdata)
            except ValueError:
                raise TextError(f"bad hex in EDNS option {token.text!r}") from None
            options.append((parse_int(code, 16, "EDNS option code"), data))
        return cls(tuple(options))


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
