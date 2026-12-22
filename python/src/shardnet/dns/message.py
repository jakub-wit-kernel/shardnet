# SPDX-License-Identifier: Apache-2.0
"""DNS messages: header, question and the three record sections.

:class:`Message` is a mutable working object: servers build responses by
appending to its sections, then call :meth:`Message.to_wire`. Decoding is
strict. Every count in the header must be matched by complete records,
and bytes left over after the last section are an error, because a
lenient parser is exactly what an attacker probing for cache poisoning
looks for.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field, replace

from .constants import (
    Flag,
    Opcode,
    Rcode,
    RRClass,
    RRType,
    class_from_text,
    class_to_text,
    type_from_text,
    type_to_text,
)
from .errors import TextError, WireError
from .name import ROOT, Name
from .rdata import OPT, Rdata, decode_rdata, rdata_from_text
from .text import MAX_TTL, Token, parse_ttl, tokenize
from .wire import Reader, Writer

__all__ = [
    "HEADER_SIZE",
    "Edns",
    "Message",
    "Question",
    "ResourceRecord",
    "parse_rr_fields",
]

HEADER_SIZE = 12

_NO_FLAGS = Flag(0)
_FLAG_MASK = int(Flag.QR | Flag.AA | Flag.TC | Flag.RD | Flag.RA | Flag.AD | Flag.CD)


@dataclass(frozen=True, slots=True)
class Question:
    name: Name
    rrtype: int
    rrclass: int = RRClass.IN

    def to_wire(self, w: Writer) -> None:
        w.name(self.name)
        w.u16(self.rrtype)
        w.u16(self.rrclass)

    @classmethod
    def from_wire(cls, r: Reader) -> Question:
        return cls(r.name(), r.u16(), r.u16())

    def matches(self, other: Question) -> bool:
        """Same name (ignoring case), type and class."""
        return (
            self.name == other.name
            and self.rrtype == other.rrtype
            and self.rrclass == other.rrclass
        )

    def to_text(self) -> str:
        return f"{self.name} {class_to_text(self.rrclass)} {type_to_text(self.rrtype)}"


@dataclass(frozen=True, slots=True)
class ResourceRecord:
    """One resource record. ``rrtype`` is explicit so opaque rdata works."""

    name: Name
    rrtype: int
    rrclass: int
    ttl: int
    rdata: Rdata

    @classmethod
    def make(
        cls, name: Name, ttl: int, rdata: Rdata, rrclass: int = RRClass.IN
    ) -> ResourceRecord:
        """A record of the type ``rdata`` is registered for."""
        if not rdata.rrtype:
            raise ValueError("opaque rdata needs an explicit rrtype")
        return cls(name, rdata.rrtype, rrclass, ttl, rdata)

    def with_ttl(self, ttl: int) -> ResourceRecord:
        return replace(self, ttl=ttl)

    def with_name(self, name: Name) -> ResourceRecord:
        return replace(self, name=name)

    def to_wire(self, w: Writer, *, compress: bool = True) -> None:
        w.name(self.name, compress=compress)
        w.u16(self.rrtype)
        w.u16(self.rrclass)
        w.u32(self.ttl)
        length_at = w.mark()
        w.u16(0)
        self.rdata.to_wire(w, compress=compress)
        w.patch_u16(length_at, len(w) - length_at - 2)

    @classmethod
    def from_wire(cls, r: Reader) -> ResourceRecord:
        name = r.name()
        rrtype = r.u16()
        rrclass = r.u16()
        ttl = r.u32()
        rdata = decode_rdata(rrtype, r.sub(r.u16()))
        return cls(name, rrtype, rrclass, ttl, rdata)

    def to_text(self, origin: Name | None = None) -> str:
        owner = (
            self.name.to_text()
            if origin is None
            else self.name.to_relative_text(origin)
        )
        return (
            f"{owner}\t{self.ttl}\t{class_to_text(self.rrclass)}\t"
            f"{type_to_text(self.rrtype)}\t{self.rdata.to_text(origin)}"
        )

    @classmethod
    def from_text(cls, text: str, origin: Name | None = None) -> ResourceRecord:
        """Parse ``owner [ttl] [class] type rdata`` on one line."""
        tokens = tokenize(text)
        if not tokens:
            raise TextError("empty record")
        name = Name.from_text(tokens[0].text, origin)
        ttl, rrclass, rrtype, rest = parse_rr_fields(tokens[1:])
        if ttl is None:
            raise TextError("record has no TTL")
        rdata = rdata_from_text(rrtype, rest, origin)
        return cls(name, rrtype, RRClass.IN if rrclass is None else rrclass, ttl, rdata)


def _try_class(text: str) -> int | None:
    try:
        return class_from_text(text)
    except ValueError:
        return None


def parse_rr_fields(
    tokens: Sequence[Token],
) -> tuple[int | None, int | None, int, Sequence[Token]]:
    """Split ``[ttl] [class] type rdata...`` (TTL and class in any order).

    Returns the TTL and class when present, the type, and the rdata
    tokens. Shared by single-record parsing and the zone file reader,
    which fills the missing TTL and class from its own state.
    """
    ttl: int | None = None
    rrclass: int | None = None
    i = 0
    while i < len(tokens):
        text = tokens[i].text
        if tokens[i].quoted:
            break
        if ttl is None and text[:1].isdigit():
            ttl = parse_ttl(text)
        elif rrclass is None and (value := _try_class(text)) is not None:
            rrclass = value
        else:
            break
        i += 1
    if i >= len(tokens):
        raise TextError("record has no type")
    try:
        rrtype = type_from_text(tokens[i].text)
    except ValueError as e:
        raise TextError(str(e)) from None
    return ttl, rrclass, rrtype, tokens[i + 1 :]


def _rrsets(records: Sequence[ResourceRecord]) -> list[list[ResourceRecord]]:
    """Group consecutive records with the same owner, type and class."""
    groups: list[list[ResourceRecord]] = []
    for rr in records:
        if groups:
            last = groups[-1][0]
            if (last.name, last.rrtype, last.rrclass) == (
                rr.name,
                rr.rrtype,
                rr.rrclass,
            ):
                groups[-1].append(rr)
                continue
        groups.append([rr])
    return groups


@dataclass(frozen=True, slots=True)
class Edns:
    """EDNS0 parameters carried by the OPT pseudo-record (RFC 6891)."""

    payload: int = 1232
    version: int = 0
    dnssec_ok: bool = False
    options: tuple[tuple[int, bytes], ...] = ()

    def to_record(self, rcode: int) -> ResourceRecord:
        """The OPT record, carrying the upper 8 bits of ``rcode``."""
        ttl = (rcode >> 4) << 24 | (self.version & 0xFF) << 16
        if self.dnssec_ok:
            ttl |= 0x8000
        return ResourceRecord(ROOT, RRType.OPT, self.payload, ttl, OPT(self.options))

    @classmethod
    def from_record(cls, rr: ResourceRecord) -> tuple[Edns, int]:
        """The EDNS parameters and the extended RCODE bits (already shifted)."""
        if not rr.name.is_root():
            raise WireError("OPT record owner must be the root")
        if not isinstance(rr.rdata, OPT):
            raise WireError("OPT record without OPT rdata")
        edns = cls(
            payload=rr.rrclass,
            version=(rr.ttl >> 16) & 0xFF,
            dnssec_ok=bool(rr.ttl & 0x8000),
            options=rr.rdata.options,
        )
        return edns, (rr.ttl >> 24) << 4


@dataclass(slots=True)
class Message:
    """A DNS message (see the module docstring)."""

    id: int = 0
    flags: Flag = _NO_FLAGS
    opcode: int = Opcode.QUERY
    rcode: int = Rcode.NOERROR
    questions: list[Question] = field(default_factory=list)
    answer: list[ResourceRecord] = field(default_factory=list)
    authority: list[ResourceRecord] = field(default_factory=list)
    additional: list[ResourceRecord] = field(default_factory=list)
    edns: Edns | None = None

    @property
    def question(self) -> Question:
        """The single question of an ordinary query."""
        if len(self.questions) != 1:
            raise ValueError(f"message has {len(self.questions)} questions")
        return self.questions[0]

    def make_response(self) -> Message:
        """An empty response echoing the ID, opcode, question, RD and CD."""
        return Message(
            id=self.id,
            flags=Flag.QR | (self.flags & (Flag.RD | Flag.CD)),
            opcode=self.opcode,
            questions=list(self.questions),
        )

    def _header_word(self) -> int:
        if self.rcode > 0xF and self.edns is None:
            raise ValueError(f"rcode {self.rcode} needs EDNS")
        if self.rcode > 0xFFF:
            raise ValueError(f"rcode {self.rcode} does not fit in 12 bits")
        return int(self.flags) | (self.opcode & 0xF) << 11 | (self.rcode & 0xF)

    def to_wire(self, max_size: int | None = None) -> bytes:
        """Encode; with ``max_size``, truncate to fit and set TC if needed.

        Truncation drops whole RRsets from the end, never part of one
        (RFC 2181 section 9). Losing answer or authority data sets TC so
        the client retries over TCP; losing additional data does not,
        since that section is optional. The OPT record is always kept,
        because the client needs it to learn our payload size.
        """
        w = Writer()
        w.u16(self.id)
        w.u16(self._header_word())
        w.write(bytes(8))  # section counts, patched below
        for q in self.questions:
            q.to_wire(w)
        opt = None if self.edns is None else self.edns.to_record(self.rcode)
        limit = None
        if max_size is not None:
            limit = max_size - (0 if opt is None else 11 + len(opt.rdata.to_bytes()))
        counts = [len(self.questions)]
        truncated = False
        set_tc = False
        for index, section in enumerate((self.answer, self.authority, self.additional)):
            written = 0
            for rrset in _rrsets(section) if not truncated else ():
                mark = w.mark()
                for rr in rrset:
                    rr.to_wire(w)
                if limit is not None and len(w) > limit:
                    w.rollback(mark)
                    truncated = True
                    set_tc = index < 2
                    break
                written += len(rrset)
            counts.append(written)
        if opt is not None:
            opt.to_wire(w)
            counts[3] += 1
        if set_tc:
            w.patch_u16(2, self._header_word() | Flag.TC)
        for i, count in enumerate(counts):
            w.patch_u16(4 + 2 * i, count)
        return w.getvalue()

    @classmethod
    def from_wire(cls, data: bytes) -> Message:
        """Decode a whole message; raises :class:`WireError` if malformed."""
        r = Reader(data)
        if r.remaining() < HEADER_SIZE:
            raise WireError(f"message shorter than the {HEADER_SIZE}-byte header")
        msg = cls(id=r.u16())
        word = r.u16()
        msg.flags = Flag(word & _FLAG_MASK)
        msg.opcode = (word >> 11) & 0xF
        msg.rcode = word & 0xF
        qd, an, ns, ar = r.u16(), r.u16(), r.u16(), r.u16()
        msg.questions = [Question.from_wire(r) for _ in range(qd)]
        for count, section in (
            (an, msg.answer),
            (ns, msg.authority),
            (ar, msg.additional),
        ):
            for _ in range(count):
                rr = ResourceRecord.from_wire(r)
                if rr.rrtype == RRType.OPT:
                    msg._take_opt(rr, section is msg.additional)
                    continue
                if rr.ttl > MAX_TTL:
                    # RFC 2181 section 8: treat TTLs with the top bit set as 0.
                    rr = rr.with_ttl(0)
                section.append(rr)
        if r.remaining():
            raise WireError(f"{r.remaining()} trailing bytes after the message")
        return msg

    def _take_opt(self, rr: ResourceRecord, in_additional: bool) -> None:
        if not in_additional:
            raise WireError("OPT record outside the additional section")
        if self.edns is not None:
            raise WireError("more than one OPT record")
        self.edns, extended = Edns.from_record(rr)
        self.rcode |= extended
