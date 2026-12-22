# SPDX-License-Identifier: Apache-2.0
"""Malformed and mutated messages must fail cleanly with WireError."""

from __future__ import annotations

import contextlib
import random
import time

import pytest

from shardnet.dns.constants import Flag, RRType
from shardnet.dns.errors import WireError
from shardnet.dns.message import Edns, Message, Question, ResourceRecord
from shardnet.dns.name import Name

RECORDS = [
    "www.example.com. 300 IN A 192.0.2.1",
    "www.example.com. 300 IN AAAA 2001:db8::1",
    "example.com. 3600 IN NS ns1.example.com.",
    "alias.example.com. 60 IN CNAME www.example.com.",
    "1.2.0.192.in-addr.arpa. 60 IN PTR www.example.com.",
    "example.com. 60 IN SOA ns1 hostmaster.example.com. 1 2 3 4 5",
    "example.com. 60 IN MX 10 mail.example.com.",
    'example.com. 60 IN TXT "v=spf1 -all" "second string"',
    "_sip._udp.example.com. 60 IN SRV 1 2 5060 sip.example.com.",
    'example.com. 60 IN CAA 0 issue "ca.example.net"',
    "example.com. 60 IN TYPE65280 \\# 3 010203",
]


def rich_message() -> Message:
    origin = Name.from_text("example.com.")
    records = [ResourceRecord.from_text(text, origin) for text in RECORDS]
    return Message(
        id=0x1234,
        flags=Flag.QR | Flag.AA | Flag.RD,
        questions=[Question(Name.from_text("www.example.com."), RRType.A)],
        answer=records[:5],
        authority=records[5:8],
        additional=records[8:],
        edns=Edns(payload=1232, dnssec_ok=True, options=((10, b"\x00" * 8),)),
    )


def test_every_type_round_trips_in_one_message() -> None:
    msg = rich_message()
    assert Message.from_wire(msg.to_wire()) == msg


def test_every_truncation_raises_wire_error() -> None:
    data = rich_message().to_wire()
    for cut in range(len(data)):
        with pytest.raises(WireError):
            Message.from_wire(data[:cut])


def test_random_mutations_decode_or_fail_cleanly() -> None:
    rng = random.Random(1035)
    data = rich_message().to_wire()
    decoded = 0
    deadline = time.monotonic() + 5
    for _ in range(3000):
        mutant = bytearray(data)
        for _ in range(rng.randint(1, 4)):
            mutant[rng.randrange(len(mutant))] = rng.randrange(256)
        try:
            msg = Message.from_wire(bytes(mutant))
        except WireError:
            continue
        decoded += 1
        # Whatever decodes must also re-encode to an equal message.
        assert Message.from_wire(msg.to_wire()) == msg
    assert time.monotonic() < deadline
    assert decoded > 0


def test_random_garbage_fails_cleanly() -> None:
    rng = random.Random(4592)
    for size in range(0, 300, 3):
        blob = bytes(rng.randrange(256) for _ in range(size))
        with contextlib.suppress(WireError):
            Message.from_wire(blob)


def header(qd: int = 0, an: int = 0, ns: int = 0, ar: int = 0) -> bytes:
    return b"\x00\x01\x81\x00" + b"".join(
        n.to_bytes(2, "big") for n in (qd, an, ns, ar)
    )


@pytest.mark.parametrize(
    ("body", "match"),
    [
        (b"\xc0\x0c\x00\x01\x00\x01", "backwards"),  # question name points at itself
        (b"\xc0\x0e\x00\x01\x00\x01", "backwards"),  # forward pointer
        (b"\xc0\xff\x00\x01\x00\x01", "backwards"),  # pointer past the end
        (b"\x40abc\x00\x00\x01\x00\x01", "label type"),
        (b"\x3fabc", "truncated"),
        (b"\x00\x00\x01", "truncated"),
    ],
)
def test_malicious_questions(body: bytes, match: str) -> None:
    with pytest.raises(WireError, match=match):
        Message.from_wire(header(qd=1) + body)


def test_pointer_loop_between_question_and_answer() -> None:
    # The question name points at the answer owner, which points back.
    question = b"\xc0\x12\x00\x01\x00\x01"
    answer = b"\xc0\x0c\x00\x01\x00\x01\x00\x00\x00\x3c\x00\x04\x01\x02\x03\x04"
    with pytest.raises(WireError, match="backwards"):
        Message.from_wire(header(qd=1, an=1) + question + answer)


def test_oversized_label_count_name() -> None:
    name = b"\x01a" * 128 + b"\x00"
    with pytest.raises(WireError, match="longer than 255"):
        Message.from_wire(header(qd=1) + name + b"\x00\x01\x00\x01")


@pytest.mark.parametrize(
    ("rrtype", "rdata"),
    [
        (RRType.A, b"\x01\x02\x03"),
        (RRType.AAAA, b"\x00" * 17),
        (RRType.MX, b"\x00\x0a"),
        (RRType.SOA, b"\x00\x00\x00\x00"),
        (RRType.TXT, b"\x09short"),
        (RRType.SRV, b"\x00\x01\x00\x02\x00"),
        (RRType.CAA, b"\x00\x05iss"),
        (RRType.NS, b"\x03ns1"),
    ],
)
def test_truncated_rdata(rrtype: int, rdata: bytes) -> None:
    record = b"\x00" + rrtype.to_bytes(2, "big") + b"\x00\x01\x00\x00\x00\x3c"
    record += len(rdata).to_bytes(2, "big") + rdata
    with pytest.raises(WireError):
        Message.from_wire(header(an=1) + record)


def test_rdata_name_may_not_run_past_rdlength() -> None:
    # The NS target "\x03ns1\x00" is 5 bytes, but rdlength says 3.
    record = b"\x00\x00\x02\x00\x01\x00\x00\x00\x3c\x00\x03\x03ns1\x00"
    with pytest.raises(WireError):
        Message.from_wire(header(an=1) + record)


def test_huge_counts_fail_fast() -> None:
    start = time.monotonic()
    with pytest.raises(WireError):
        Message.from_wire(header(0xFFFF, 0xFFFF, 0xFFFF, 0xFFFF) + b"\x00" * 64)
    assert time.monotonic() - start < 1
