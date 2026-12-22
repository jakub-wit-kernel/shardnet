# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

from shardnet.dns.constants import Flag, Rcode, RRType
from shardnet.dns.dig import format_message, format_short
from shardnet.dns.message import Edns, Message, Question, ResourceRecord
from shardnet.dns.name import Name


def sample() -> Message:
    msg = Message(
        id=4242,
        flags=Flag.QR | Flag.AA | Flag.RD,
        questions=[Question(Name.from_text("www.example.com."), RRType.A)],
        edns=Edns(payload=1232, dnssec_ok=True),
    )
    msg.answer += [
        ResourceRecord.from_text("www.example.com. 300 IN CNAME web.example.com."),
        ResourceRecord.from_text("web.example.com. 300 IN A 192.0.2.1"),
    ]
    msg.additional.append(
        ResourceRecord.from_text("ns1.example.com. 60 IN A 192.0.2.53")
    )
    return msg


def test_full_output() -> None:
    assert format_message(sample()).splitlines() == [
        ";; ->>HEADER<<- opcode: QUERY, status: NOERROR, id: 4242",
        ";; flags: qr aa rd; QUERY: 1, ANSWER: 2, AUTHORITY: 0, ADDITIONAL: 2",
        "",
        ";; OPT PSEUDOSECTION:",
        "; EDNS: version: 0, flags: do; udp: 1232",
        "",
        ";; QUESTION SECTION:",
        ";www.example.com.\t\tIN\tA",
        "",
        ";; ANSWER SECTION:",
        "www.example.com.\t\t300\tIN\tCNAME\tweb.example.com.",
        "web.example.com.\t\t300\tIN\tA\t192.0.2.1",
        "",
        ";; ADDITIONAL SECTION:",
        "ns1.example.com.\t\t60\tIN\tA\t192.0.2.53",
    ]


def test_negative_output_without_edns() -> None:
    msg = Message(id=1, flags=Flag.QR, rcode=Rcode.NXDOMAIN)
    msg.authority.append(
        ResourceRecord.from_text(
            "example.com. 60 IN SOA ns1.example.com. h.example.com. 1 2 3 4 5"
        )
    )
    text = format_message(msg)
    assert "status: NXDOMAIN" in text
    assert ";; flags: qr; QUERY: 0, ANSWER: 0, AUTHORITY: 1, ADDITIONAL: 0" in text
    assert ";; AUTHORITY SECTION:" in text
    assert "OPT" not in text
    assert "QUESTION" not in text


def test_edns_options_are_listed() -> None:
    msg = Message(edns=Edns(options=((10, b"\x01\x02"),)))
    assert "; OPTION 10: 0102" in format_message(msg)
    assert "flags:; udp: 1232" in format_message(msg)


def test_short_output() -> None:
    assert format_short(sample()) == "web.example.com.\n192.0.2.1"
    assert format_short(Message()) == ""
