# SPDX-License-Identifier: Apache-2.0
"""dig-style text rendering of DNS messages.

The layout follows dig's, which people know how to read and existing
scripts know how to scrape: a header comment with opcode, status and
ID, the flag list and section counts, the EDNS pseudo-section, then one
block per non-empty section with records in zone-file form. ``+short``
output is just the rdata of the answer section, one per line.
"""

from __future__ import annotations

from .constants import Flag, class_to_text, opcode_to_text, rcode_to_text, type_to_text
from .message import Message, ResourceRecord

__all__ = ["format_message", "format_short"]

_FLAG_ORDER = (
    (Flag.QR, "qr"),
    (Flag.AA, "aa"),
    (Flag.TC, "tc"),
    (Flag.RD, "rd"),
    (Flag.RA, "ra"),
    (Flag.AD, "ad"),
    (Flag.CD, "cd"),
)


def _record_line(rr: ResourceRecord) -> str:
    return (
        f"{rr.name}\t\t{rr.ttl}\t{class_to_text(rr.rrclass)}\t"
        f"{type_to_text(rr.rrtype)}\t{rr.rdata.to_text()}"
    )


def format_message(msg: Message) -> str:
    """The full dig-style rendering of ``msg``."""
    flags = " ".join(text for flag, text in _FLAG_ORDER if flag in msg.flags)
    additional = len(msg.additional) + (msg.edns is not None)
    lines = [
        f";; ->>HEADER<<- opcode: {opcode_to_text(msg.opcode)}, "
        f"status: {rcode_to_text(msg.rcode)}, id: {msg.id}",
        f";; flags: {flags}; QUERY: {len(msg.questions)}, "
        f"ANSWER: {len(msg.answer)}, AUTHORITY: {len(msg.authority)}, "
        f"ADDITIONAL: {additional}",
    ]
    if msg.edns is not None:
        edns_flags = " do" if msg.edns.dnssec_ok else ""
        lines += [
            "",
            ";; OPT PSEUDOSECTION:",
            f"; EDNS: version: {msg.edns.version}, flags:{edns_flags}; "
            f"udp: {msg.edns.payload}",
        ]
        lines += [f"; OPTION {code}: {data.hex()}" for code, data in msg.edns.options]
    if msg.questions:
        lines += ["", ";; QUESTION SECTION:"]
        lines += [
            f";{q.name}\t\t{class_to_text(q.rrclass)}\t{type_to_text(q.rrtype)}"
            for q in msg.questions
        ]
    for title, records in (
        ("ANSWER", msg.answer),
        ("AUTHORITY", msg.authority),
        ("ADDITIONAL", msg.additional),
    ):
        if records:
            lines += ["", f";; {title} SECTION:"]
            lines += [_record_line(rr) for rr in records]
    return "\n".join(lines)


def format_short(msg: Message) -> str:
    """dig ``+short``: the answer rdata, one record per line."""
    return "\n".join(rr.rdata.to_text() for rr in msg.answer)
