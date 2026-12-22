# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import pytest

from shardnet.dns.constants import Flag, Opcode, Rcode, RRClass, RRType
from shardnet.dns.errors import TextError, WireError
from shardnet.dns.message import (
    Edns,
    Message,
    Question,
    ResourceRecord,
    parse_rr_fields,
)
from shardnet.dns.name import ROOT, Name
from shardnet.dns.rdata import OPT, GenericRdata
from shardnet.dns.text import tokenize

WWW = Name.from_text("www.example.com.")


def rr(text: str) -> ResourceRecord:
    return ResourceRecord.from_text(text)


def sample() -> Message:
    msg = Message(
        id=0xBEEF,
        flags=Flag.QR | Flag.AA | Flag.RD,
        rcode=Rcode.NXDOMAIN,
        questions=[Question(WWW, RRType.A)],
    )
    msg.answer.append(rr("www.example.com. 300 IN A 192.0.2.1"))
    msg.authority.append(rr("example.com. 3600 IN NS ns1.example.com."))
    msg.additional.append(rr("ns1.example.com. 3600 IN AAAA 2001:db8::53"))
    return msg


def test_message_round_trip() -> None:
    msg = sample()
    assert Message.from_wire(msg.to_wire()) == msg


def test_header_layout() -> None:
    data = sample().to_wire()
    assert data[:12] == bytes.fromhex("beef 8503 0001 0001 0001 0001")


def test_opcode_and_flags_decode() -> None:
    msg = Message(id=1, flags=Flag.TC | Flag.CD | Flag.AD, opcode=Opcode.NOTIFY)
    back = Message.from_wire(msg.to_wire())
    assert back.opcode == Opcode.NOTIFY
    assert back.flags == Flag.TC | Flag.CD | Flag.AD


def test_reserved_z_bit_is_dropped() -> None:
    data = bytearray(Message(id=1).to_wire())
    data[3] |= 0x40
    assert Message.from_wire(bytes(data)).flags == Flag(0)


def test_compression_is_used_across_sections() -> None:
    data = sample().to_wire()
    assert data.count(b"\x07example") == 1


def test_rcode_above_15_needs_edns() -> None:
    with pytest.raises(ValueError, match="needs EDNS"):
        Message(rcode=Rcode.BADVERS).to_wire()


def test_make_response_echoes_query_fields() -> None:
    query = Message(
        id=7, flags=Flag.RD | Flag.CD | Flag.AD, questions=[Question(WWW, 1)]
    )
    resp = query.make_response()
    assert resp.id == 7
    assert resp.flags == Flag.QR | Flag.RD | Flag.CD
    assert resp.questions == query.questions
    assert resp.question == Question(WWW, 1)


def test_question_accessor_requires_exactly_one() -> None:
    with pytest.raises(ValueError, match="0 questions"):
        _ = Message().question


def test_question_matching_ignores_case() -> None:
    a = Question(Name.from_text("WWW.example.com."), RRType.A)
    assert a.matches(Question(WWW, RRType.A))
    assert not a.matches(Question(WWW, RRType.AAAA))
    assert not a.matches(Question(WWW, RRType.A, RRClass.CH))
    assert a.to_text() == "WWW.example.com. IN A"


def test_record_text_round_trip() -> None:
    record = rr("www.example.com. 300 IN MX 10 mail.example.com.")
    assert record.to_text() == "www.example.com.\t300\tIN\tMX\t10 mail.example.com."
    assert rr(record.to_text()) == record
    origin = Name.from_text("example.com.")
    assert record.to_text(origin) == "www\t300\tIN\tMX\t10 mail"
    assert ResourceRecord.from_text(record.to_text(origin), origin) == record


def test_record_text_class_and_ttl_in_either_order() -> None:
    assert rr("a. IN 60 A 1.2.3.4") == rr("a. 60 IN A 1.2.3.4")
    assert rr("a. 60 A 1.2.3.4").rrclass == RRClass.IN
    assert rr("a. CH 60 TXT x").rrclass == RRClass.CH


def test_record_text_errors() -> None:
    with pytest.raises(TextError, match="empty record"):
        rr("")
    with pytest.raises(TextError, match="no TTL"):
        rr("a. IN A 1.2.3.4")
    with pytest.raises(TextError, match="no type"):
        rr("a. 60 IN")
    with pytest.raises(TextError, match="unknown type"):
        rr("a. 60 IN BOGUS 1")


def test_parse_rr_fields_stops_at_the_type() -> None:
    ttl, rrclass, rrtype, rest = parse_rr_fields(tokenize("1h TXT IN 300"))
    assert (ttl, rrclass, rrtype) == (3600, None, RRType.TXT)
    assert [t.text for t in rest] == ["IN", "300"]


def test_unknown_type_round_trips_through_a_message() -> None:
    record = ResourceRecord(WWW, 65280, RRClass.IN, 60, GenericRdata(b"\x01\x02"))
    msg = Message(answer=[record])
    assert Message.from_wire(msg.to_wire()).answer == [record]
    with pytest.raises(ValueError, match="explicit rrtype"):
        ResourceRecord.make(WWW, 60, GenericRdata(b""))


def test_ttl_with_top_bit_set_reads_as_zero() -> None:
    msg = Message(answer=[rr("a. 60 IN A 1.2.3.4").with_ttl(0x80000000)])
    assert Message.from_wire(msg.to_wire()).answer[0].ttl == 0


def test_short_header() -> None:
    with pytest.raises(WireError, match="header"):
        Message.from_wire(b"\x00" * 11)


def test_counts_larger_than_the_data() -> None:
    data = bytearray(sample().to_wire())
    data[7] = 2  # claim two answers
    with pytest.raises(WireError):
        Message.from_wire(bytes(data))


def test_trailing_bytes_after_message() -> None:
    with pytest.raises(WireError, match="trailing"):
        Message.from_wire(sample().to_wire() + b"\x00")


def test_rdlength_overrunning_the_message() -> None:
    data = bytearray(Message(answer=[rr("a. 60 IN A 1.2.3.4")]).to_wire())
    data[-6] = 0x10  # rdlength high byte
    with pytest.raises(WireError, match="truncated"):
        Message.from_wire(bytes(data))


def test_edns_round_trip() -> None:
    msg = sample()
    msg.edns = Edns(payload=4096, dnssec_ok=True, options=((10, b"cookie!!"),))
    data = msg.to_wire()
    back = Message.from_wire(data)
    assert back.edns == msg.edns
    assert back.additional == msg.additional
    assert back == msg
    # The OPT record is counted in ARCOUNT but kept out of .additional.
    assert data[10:12] == b"\x00\x02"


def test_extended_rcode_travels_in_the_opt_record() -> None:
    msg = Message(id=1, flags=Flag.QR, rcode=Rcode.BADVERS, edns=Edns(version=0))
    data = msg.to_wire()
    assert data[3] & 0xF == 0  # BADVERS is 16: the low 4 bits are zero
    back = Message.from_wire(data)
    assert back.rcode == Rcode.BADVERS
    assert Message.from_wire(Message(rcode=0xFFF, edns=Edns()).to_wire()).rcode == 0xFFF
    with pytest.raises(ValueError, match="12 bits"):
        Message(rcode=0x1000, edns=Edns()).to_wire()


def test_edns_version_and_payload() -> None:
    back = Message.from_wire(Message(edns=Edns(payload=512, version=1)).to_wire())
    assert back.edns == Edns(payload=512, version=1)


def opt_record(name: Name = ROOT) -> ResourceRecord:
    return ResourceRecord(name, RRType.OPT, 1232, 0, OPT())


def raw_message(**sections: list[ResourceRecord]) -> bytes:
    # Encode OPT records exactly where the test puts them.
    return Message(**sections).to_wire()  # type: ignore[arg-type]


def test_two_opt_records_are_malformed() -> None:
    data = raw_message(additional=[opt_record(), opt_record()])
    with pytest.raises(WireError, match="more than one OPT"):
        Message.from_wire(data)


def test_opt_outside_additional_is_malformed() -> None:
    with pytest.raises(WireError, match="outside the additional"):
        Message.from_wire(raw_message(answer=[opt_record()]))


def test_opt_owner_must_be_root() -> None:
    with pytest.raises(WireError, match="root"):
        Message.from_wire(raw_message(additional=[opt_record(WWW)]))


def test_opt_options_text_round_trip() -> None:
    rdata = OPT(((10, b"\x01\x02"), (12, b"")))
    assert rdata.to_text() == "10:0102 12:"
    assert OPT.from_text(tokenize(rdata.to_text())) == rdata
    with pytest.raises(TextError, match="code:hex"):
        OPT.from_text(tokenize("10"))
    with pytest.raises(TextError, match="bad hex"):
        OPT.from_text(tokenize("10:zz"))


def test_truncated_edns_option() -> None:
    record = ResourceRecord(
        ROOT, RRType.OPT, 1232, 0, GenericRdata(b"\x00\x0a\x00\x05ab")
    )
    with pytest.raises(WireError, match="truncated"):
        Message.from_wire(Message(additional=[record]).to_wire())


def big_answer(count: int) -> Message:
    msg = Message(id=9, flags=Flag.QR | Flag.AA, questions=[Question(WWW, RRType.TXT)])
    for i in range(count):
        msg.answer.append(rr(f'www.example.com. 60 IN TXT "{i:03d}{"x" * 90}"'))
    return msg


def test_no_truncation_when_it_fits() -> None:
    msg = sample()
    assert msg.to_wire(512) == msg.to_wire()


def test_answer_overflow_sets_tc_and_drops_the_whole_rrset() -> None:
    data = big_answer(10).to_wire(512)
    assert len(data) <= 512
    back = Message.from_wire(data)
    assert Flag.TC in back.flags
    # All ten TXT records form one RRset: none may be sent on their own.
    assert back.answer == []
    assert back.questions == [Question(WWW, RRType.TXT)]


def test_truncation_keeps_complete_rrsets() -> None:
    msg = big_answer(0)
    msg.answer.append(rr("www.example.com. 60 IN CNAME web.example.com."))
    for i in range(8):
        msg.answer.append(rr(f'web.example.com. 60 IN TXT "{i}{"y" * 90}"'))
    back = Message.from_wire(msg.to_wire(512))
    assert Flag.TC in back.flags
    assert [r.rrtype for r in back.answer] == [RRType.CNAME]


def test_additional_overflow_is_dropped_without_tc() -> None:
    msg = sample()
    for i in range(30):
        msg.additional.append(rr(f"ns{i}.example.com. 60 IN AAAA 2001:db8::{i:x}"))
    back = Message.from_wire(msg.to_wire(512))
    assert Flag.TC not in back.flags
    assert back.answer == msg.answer
    assert back.authority == msg.authority
    assert 0 < len(back.additional) < len(msg.additional)


def test_authority_overflow_sets_tc_and_empties_additional() -> None:
    msg = big_answer(0)
    for i in range(40):
        msg.authority.append(rr(f"example.com. 60 IN NS ns{i:02d}.example.net."))
    msg.additional.append(rr("ns00.example.net. 60 IN A 192.0.2.1"))
    back = Message.from_wire(msg.to_wire(512))
    assert Flag.TC in back.flags
    assert back.authority == []
    assert back.additional == []


def test_opt_record_survives_truncation() -> None:
    msg = big_answer(10)
    msg.edns = Edns(payload=512, options=((10, b"x" * 16),))
    data = msg.to_wire(512)
    assert len(data) <= 512
    back = Message.from_wire(data)
    assert back.edns == msg.edns
    assert Flag.TC in back.flags


def test_larger_limits_fit_more() -> None:
    assert Flag.TC not in Message.from_wire(big_answer(10).to_wire(4096)).flags
