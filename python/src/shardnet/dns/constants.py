# SPDX-License-Identifier: Apache-2.0
"""Protocol numbers: record types, classes, opcodes, response codes, flags.

Types and classes travel through the codec as plain ``int`` so that values
this package has no name for survive a round trip unchanged. The enums
give the well-known values names, and :func:`type_to_text` /
:func:`type_from_text` add the RFC 3597 ``TYPE<n>`` / ``CLASS<n>``
spellings for everything else.
"""

from __future__ import annotations

import enum

__all__ = [
    "Flag",
    "Opcode",
    "RRClass",
    "RRType",
    "Rcode",
    "class_from_text",
    "class_to_text",
    "opcode_to_text",
    "rcode_to_text",
    "type_from_text",
    "type_to_text",
]


class RRType(enum.IntEnum):
    """Resource record types this package knows by name."""

    A = 1
    NS = 2
    CNAME = 5
    SOA = 6
    PTR = 12
    MX = 15
    TXT = 16
    AAAA = 28
    SRV = 33
    OPT = 41
    DS = 43
    IXFR = 251
    AXFR = 252
    ANY = 255
    CAA = 257


class RRClass(enum.IntEnum):
    """Resource record classes. Only IN carries zone data here."""

    IN = 1
    CH = 3
    HS = 4
    NONE = 254
    ANY = 255


class Opcode(enum.IntEnum):
    QUERY = 0
    IQUERY = 1
    STATUS = 2
    NOTIFY = 4
    UPDATE = 5


class Rcode(enum.IntEnum):
    """Response codes; values above 15 need EDNS (the extended RCODE)."""

    NOERROR = 0
    FORMERR = 1
    SERVFAIL = 2
    NXDOMAIN = 3
    NOTIMP = 4
    REFUSED = 5
    YXDOMAIN = 6
    YXRRSET = 7
    NXRRSET = 8
    NOTAUTH = 9
    NOTZONE = 10
    BADVERS = 16


class Flag(enum.IntFlag):
    """Header flag bits, at their positions in the 16-bit flags word."""

    QR = 0x8000
    AA = 0x0400
    TC = 0x0200
    RD = 0x0100
    RA = 0x0080
    AD = 0x0020
    CD = 0x0010


def _enum_to_text(enum_type: type[enum.IntEnum], prefix: str, value: int) -> str:
    try:
        return enum_type(value).name
    except ValueError:
        return f"{prefix}{value}"


def _enum_from_text(
    enum_type: type[enum.IntEnum], prefix: str, text: str, limit: int
) -> int:
    upper = text.upper()
    member = enum_type.__members__.get(upper)
    if member is not None:
        return int(member)
    if upper.startswith(prefix) and upper[len(prefix) :].isdigit():
        value = int(upper[len(prefix) :])
        if value <= limit:
            return value
    raise ValueError(f"unknown {prefix.lower()} {text!r}")


def type_to_text(rrtype: int) -> str:
    """``"A"`` for 1, ``"TYPE65280"`` for a type without a name."""
    return _enum_to_text(RRType, "TYPE", rrtype)


def type_from_text(text: str) -> int:
    """Inverse of :func:`type_to_text`, case-insensitive."""
    return _enum_from_text(RRType, "TYPE", text, 0xFFFF)


def class_to_text(rrclass: int) -> str:
    return _enum_to_text(RRClass, "CLASS", rrclass)


def class_from_text(text: str) -> int:
    return _enum_from_text(RRClass, "CLASS", text, 0xFFFF)


def opcode_to_text(opcode: int) -> str:
    return _enum_to_text(Opcode, "OPCODE", opcode)


def rcode_to_text(rcode: int) -> str:
    return _enum_to_text(Rcode, "RCODE", rcode)
