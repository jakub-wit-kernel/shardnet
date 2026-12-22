# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import ipaddress

import pytest

from shardnet.dns.constants import RRType
from shardnet.dns.errors import TextError, WireError
from shardnet.dns.name import Name
from shardnet.dns.rdata import (
    AAAA,
    A,
    GenericRdata,
    Rdata,
    decode_rdata,
    rdata_from_text,
)
from shardnet.dns.text import tokenize
from shardnet.dns.wire import Reader, Writer

ORIGIN = Name.from_text("example.com.")


def from_text(rrtype: int, text: str, origin: Name | None = ORIGIN) -> Rdata:
    return rdata_from_text(rrtype, tokenize(text), origin)


def wire_round_trip(rrtype: int, rdata: Rdata) -> Rdata:
    w = Writer()
    rdata.to_wire(w)
    return decode_rdata(rrtype, Reader(w.getvalue()))


def text_round_trip(rrtype: int, rdata: Rdata) -> Rdata:
    return from_text(rrtype, rdata.to_text(), None)


def check_round_trips(rrtype: int, rdata: Rdata) -> None:
    assert wire_round_trip(rrtype, rdata) == rdata
    assert text_round_trip(rrtype, rdata) == rdata
    assert decode_rdata(rrtype, Reader(rdata.to_bytes())) == rdata


def test_a() -> None:
    rdata = from_text(RRType.A, "192.0.2.1")
    assert rdata == A(ipaddress.IPv4Address("192.0.2.1"))
    assert rdata.to_bytes() == b"\xc0\x00\x02\x01"
    assert rdata.to_text() == "192.0.2.1"
    check_round_trips(RRType.A, rdata)


def test_aaaa() -> None:
    rdata = from_text(RRType.AAAA, "2001:DB8::1")
    assert isinstance(rdata, AAAA)
    assert rdata.to_text() == "2001:db8::1"
    assert len(rdata.to_bytes()) == 16
    check_round_trips(RRType.AAAA, rdata)


@pytest.mark.parametrize(
    ("rrtype", "text"),
    [
        (RRType.A, "256.0.0.1"),
        (RRType.A, "1.2.3"),
        (RRType.A, "::1"),
        (RRType.A, "1.2.3.4 5.6.7.8"),
        (RRType.AAAA, "1.2.3.4"),
        (RRType.AAAA, "1::2::3"),
        (RRType.AAAA, ""),
    ],
)
def test_bad_address_text(rrtype: int, text: str) -> None:
    with pytest.raises(TextError):
        from_text(rrtype, text)


@pytest.mark.parametrize(
    ("rrtype", "size"), [(RRType.A, 3), (RRType.A, 5), (RRType.AAAA, 15)]
)
def test_wrong_address_length_on_the_wire(rrtype: int, size: int) -> None:
    with pytest.raises(WireError, match="must be"):
        decode_rdata(rrtype, Reader(b"\x01" * size))


def test_unknown_type_is_kept_opaque() -> None:
    rdata = decode_rdata(65280, Reader(b"\x00\xffhello"))
    assert rdata == GenericRdata(b"\x00\xffhello")
    assert rdata.to_text() == "\\# 7 00ff68656c6c6f"
    check_round_trips(65280, rdata)


def test_generic_form_empty_and_split_hex() -> None:
    assert from_text(65280, "\\# 0") == GenericRdata(b"")
    assert from_text(65280, "\\# 0").to_text() == "\\# 0"
    assert from_text(65280, "\\# 4 0a0b 0C0D") == GenericRdata(b"\x0a\x0b\x0c\x0d")


def test_generic_form_for_a_known_type_decodes_it() -> None:
    assert from_text(RRType.A, "\\# 4 c0000201") == from_text(RRType.A, "192.0.2.1")
    with pytest.raises(TextError, match="generic A rdata"):
        from_text(RRType.A, "\\# 3 c00002")


@pytest.mark.parametrize(
    "text", ["\\#", "\\# x 00", "\\# 2 00", "\\# 1 0", "\\# 1 zz", "00ff"]
)
def test_bad_generic_text(text: str) -> None:
    with pytest.raises(TextError):
        from_text(65280, text)
