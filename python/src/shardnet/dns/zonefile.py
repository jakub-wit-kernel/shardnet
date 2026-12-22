# SPDX-License-Identifier: Apache-2.0
"""RFC 1035 master file reader.

The reader is a small state machine over :class:`~.text.Lexer` entries.
It tracks the current origin (``$ORIGIN``), default TTL (``$TTL``,
RFC 2308), and the owner, TTL and class of the previous record, which
RFC 1035 lets later records inherit: an indented line reuses the
previous owner, a record without a TTL takes ``$TTL`` (or else the last
explicit TTL), and a record without a class takes the last class.

Every error, whether from the lexer, a directive or an rdata parser,
surfaces as :class:`ZoneSyntaxError` with the file name and the line the
record starts on, which is what an operator needs to fix the file.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field

from .constants import RRClass
from .errors import TextError, ZoneSyntaxError
from .message import ResourceRecord, parse_rr_fields
from .name import Name
from .rdata import rdata_from_text
from .text import Entry, Lexer, Token, parse_ttl

__all__ = ["ZoneReader", "parse_zone_text"]


@dataclass
class _State:
    """Parser state that ``$INCLUDE`` saves and restores around a file."""

    origin: Name | None
    owner: Name | None = None


@dataclass
class ZoneReader:
    """Reads master-file text into resource records (module docstring)."""

    default_ttl: int | None = None
    last_ttl: int | None = None
    last_class: int = RRClass.IN
    records: list[ResourceRecord] = field(default_factory=list)

    def read(self, text: str, origin: Name | None, source: str = "<text>") -> None:
        """Parse ``text``; records accumulate in :attr:`records`."""
        state = _State(origin)
        for entry in Lexer(text, source):
            try:
                self._entry(entry, state)
            except ZoneSyntaxError:
                raise
            except TextError as e:
                raise ZoneSyntaxError(source, entry.line, str(e)) from None

    def _entry(self, entry: Entry, state: _State) -> None:
        tokens = entry.tokens
        first = tokens[0]
        if not entry.indented and not first.quoted and first.text.startswith("$"):
            self._directive(first.text.upper(), tokens[1:], state)
            return
        origin = state.origin
        if origin is None:
            raise TextError("record before $ORIGIN, and no origin was given")
        if entry.indented:
            if state.owner is None:
                raise TextError("indented record with no previous owner")
            owner, rest = state.owner, tokens
        else:
            owner, rest = Name.from_text(first.text, origin), tokens[1:]
        ttl, rrclass, rrtype, rdata_tokens = parse_rr_fields(rest)
        if ttl is None:
            ttl = self.default_ttl if self.default_ttl is not None else self.last_ttl
            if ttl is None:
                raise TextError("no TTL given and no $TTL in effect")
        else:
            self.last_ttl = ttl
        if rrclass is None:
            rrclass = self.last_class
        self.last_class = rrclass
        state.owner = owner
        rdata = rdata_from_text(rrtype, rdata_tokens, origin)
        self.records.append(ResourceRecord(owner, rrtype, rrclass, ttl, rdata))

    def _directive(self, directive: str, args: Sequence[Token], state: _State) -> None:
        if directive == "$ORIGIN":
            if len(args) != 1:
                raise TextError("$ORIGIN takes one name")
            text = args[0].text
            if state.origin is None and not text.endswith("."):
                raise TextError(f"first $ORIGIN must be absolute, got {text!r}")
            state.origin = Name.from_text(text, state.origin)
        elif directive == "$TTL":
            if len(args) != 1:
                raise TextError("$TTL takes one value")
            self.default_ttl = parse_ttl(args[0])
        else:
            raise TextError(f"unsupported directive {directive}")


def parse_zone_text(
    text: str, origin: Name | None = None, source: str = "<text>"
) -> list[ResourceRecord]:
    """All records in master-file ``text``."""
    reader = ZoneReader()
    reader.read(text, origin, source)
    return reader.records
