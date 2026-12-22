# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import ipaddress

import pytest

from shardnet.dns.constants import RRType
from shardnet.dns.errors import TextError, WireError
from shardnet.dns.name import Name
from shardnet.dns.rdata import (
    AAAA,
    CAA,
    CNAME,
    MX,
    NS,
    PTR,
    SOA,
    SRV,
    TXT,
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


@pytest.mark.parametrize(
    ("cls", "rrtype"), [(NS, RRType.NS), (CNAME, RRType.CNAME), (PTR, RRType.PTR)]
)
def test_single_name_types(cls: type[NS], rrtype: int) -> None:
    rdata = from_text(rrtype, "ns1")
    assert rdata == cls(Name.from_text("ns1.example.com."))
    assert rdata.to_text() == "ns1.example.com."
    assert rdata.to_text(ORIGIN) == "ns1"
    check_round_trips(rrtype, rdata)


def test_soa_with_ttl_units() -> None:
    rdata = from_text(RRType.SOA, "ns1 hostmaster 2026122201 1h 15m 1w 300")
    assert rdata == SOA(
        Name.from_text("ns1.example.com."),
        Name.from_text("hostmaster.example.com."),
        2026122201,
        3600,
        900,
        604800,
        300,
    )
    assert rdata.to_text(ORIGIN) == "ns1 hostmaster 2026122201 3600 900 604800 300"
    check_round_trips(RRType.SOA, rdata)


def test_soa_field_errors() -> None:
    with pytest.raises(TextError, match="needs 7 fields"):
        from_text(RRType.SOA, "ns1 hostmaster 1 2 3 4")
    with pytest.raises(TextError, match="SOA serial"):
        from_text(RRType.SOA, "ns1 hostmaster 4294967296 1 2 3 4")


def test_mx() -> None:
    rdata = from_text(RRType.MX, "10 mail.example.net.")
    assert rdata == MX(10, Name.from_text("mail.example.net."))
    assert rdata.to_text(ORIGIN) == "10 mail.example.net."
    check_round_trips(RRType.MX, rdata)
    with pytest.raises(TextError, match="MX preference"):
        from_text(RRType.MX, "65536 mail")
    with pytest.raises(TextError, match="needs 2 fields"):
        from_text(RRType.MX, "10")


def test_rdata_names_compress_against_the_message() -> None:
    w = Writer()
    w.name(ORIGIN)
    MX(5, Name.from_text("mx.example.com.")).to_wire(w)
    assert w.getvalue()[13:] == b"\x00\x05\x02mx\xc0\x00"
    r = Reader(w.getvalue())
    r.name()
    assert decode_rdata(RRType.MX, r) == MX(5, Name.from_text("mx.example.com."))


def test_truncated_and_oversized_rdata() -> None:
    with pytest.raises(WireError, match="truncated"):
        decode_rdata(RRType.MX, Reader(b"\x00"))
    with pytest.raises(WireError, match="truncated"):
        decode_rdata(RRType.SOA, Reader(b"\x00\x00\x00\x00\x00\x01"))
    with pytest.raises(WireError, match="1 trailing bytes in MX"):
        decode_rdata(RRType.MX, Reader(b"\x00\x01\x00!"))


def test_txt_multiple_strings() -> None:
    rdata = from_text(RRType.TXT, '"v=spf1 -all" second "" "q\\"x"')
    assert rdata == TXT((b"v=spf1 -all", b"second", b"", b'q"x'))
    assert rdata.to_text() == '"v=spf1 -all" "second" "" "q\\"x"'
    assert rdata.to_bytes() == b'\x0bv=spf1 -all\x06second\x00\x03q"x'
    check_round_trips(RRType.TXT, rdata)


def test_txt_binary_and_escapes() -> None:
    rdata = TXT((bytes(range(256))[:255],))
    check_round_trips(RRType.TXT, rdata)
    assert from_text(RRType.TXT, r'"\065\066"') == TXT((b"AB",))


def test_txt_limits() -> None:
    assert from_text(RRType.TXT, '"' + "x" * 255 + '"') == TXT((b"x" * 255,))
    with pytest.raises(TextError, match="255 octets"):
        from_text(RRType.TXT, '"' + "x" * 256 + '"')
    with pytest.raises(TextError, match="at least one"):
        from_text(RRType.TXT, "")


def test_txt_wire_errors() -> None:
    with pytest.raises(WireError, match="empty TXT"):
        decode_rdata(RRType.TXT, Reader(b""))
    with pytest.raises(WireError, match="truncated"):
        decode_rdata(RRType.TXT, Reader(b"\x05abc"))


def test_srv() -> None:
    rdata = from_text(RRType.SRV, "10 60 5060 sip")
    assert rdata == SRV(10, 60, 5060, Name.from_text("sip.example.com."))
    assert rdata.to_text(ORIGIN) == "10 60 5060 sip"
    check_round_trips(RRType.SRV, rdata)
    with pytest.raises(TextError, match="SRV port"):
        from_text(RRType.SRV, "1 2 70000 sip")


def test_srv_target_is_never_compressed() -> None:
    w = Writer()
    w.name(ORIGIN)
    SRV(0, 0, 53, ORIGIN).to_wire(w)
    assert w.getvalue()[13 + 6 :] == b"\x07example\x03com\x00"


def test_caa() -> None:
    rdata = from_text(RRType.CAA, '128 issue "ca.example.net; account=1"')
    assert rdata == CAA(128, b"issue", b"ca.example.net; account=1")
    assert isinstance(rdata, CAA)
    assert rdata.critical
    assert rdata.to_text() == '128 issue "ca.example.net; account=1"'
    check_round_trips(RRType.CAA, rdata)
    assert from_text(RRType.CAA, "0 iodef mailto:x@example.com") == CAA(
        0, b"iodef", b"mailto:x@example.com"
    )


@pytest.mark.parametrize("text", ['0 "" x', "0 is-sue x", "0 " + "t" * 16 + " x"])
def test_caa_bad_tag_text(text: str) -> None:
    with pytest.raises(TextError, match="CAA tag"):
        from_text(RRType.CAA, text)


def test_caa_bad_tag_wire() -> None:
    with pytest.raises(WireError, match="CAA tag"):
        decode_rdata(RRType.CAA, Reader(b"\x00\x00value"))
    with pytest.raises(WireError, match="truncated"):
        decode_rdata(RRType.CAA, Reader(b"\x00\x09issue"))
