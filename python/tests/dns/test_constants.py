# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.constants import (
    Flag,
    Rcode,
    RRClass,
    RRType,
    class_from_text,
    class_to_text,
    opcode_to_text,
    rcode_to_text,
    type_from_text,
    type_to_text,
)


@pytest.mark.parametrize("rrtype", list(RRType))
def test_named_types_round_trip(rrtype: RRType) -> None:
    assert type_from_text(type_to_text(rrtype)) == rrtype


def test_unknown_type_uses_rfc3597_spelling() -> None:
    assert type_to_text(65280) == "TYPE65280"
    assert type_from_text("type65280") == 65280
    assert type_from_text("TYPE1") == RRType.A


def test_type_names_are_case_insensitive() -> None:
    assert type_from_text("aaaa") == RRType.AAAA
    assert type_from_text("Mx") == RRType.MX


@pytest.mark.parametrize("bad", ["", "BOGUS", "TYPE", "TYPE65536", "TYPE-1", "CLASS1"])
def test_bad_type_text(bad: str) -> None:
    with pytest.raises(ValueError, match="unknown type"):
        type_from_text(bad)


def test_classes() -> None:
    assert class_to_text(RRClass.IN) == "IN"
    assert class_to_text(42) == "CLASS42"
    assert class_from_text("ch") == RRClass.CH
    assert class_from_text("CLASS42") == 42
    with pytest.raises(ValueError, match="unknown class"):
        class_from_text("A")


def test_opcode_and_rcode_text() -> None:
    assert opcode_to_text(0) == "QUERY"
    assert opcode_to_text(9) == "OPCODE9"
    assert rcode_to_text(Rcode.NXDOMAIN) == "NXDOMAIN"
    assert rcode_to_text(Rcode.BADVERS) == "BADVERS"
    assert rcode_to_text(3841) == "RCODE3841"


def test_flags_sit_at_header_bit_positions() -> None:
    word = Flag.QR | Flag.RD | Flag.RA
    assert int(word) == 0x8180
    assert Flag.AA in Flag(0x8580)
