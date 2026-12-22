# SPDX-License-Identifier: Apache-2.0
"""Authoritative answers from a set of zones.

:class:`Authority` picks the zone with the longest origin that contains
the query name and runs the RFC 1034 section 4.3.2 algorithm against
it. It is pure computation on :class:`Message` objects; transports,
size limits and malformed input are the server's business.

Negative answers carry the zone's SOA in the authority section with
TTL ``min(SOA TTL, SOA MINIMUM)``, which is how resolvers learn how long
they may cache the negative result (RFC 2308 section 3).
"""

from __future__ import annotations

from collections.abc import Iterable

from .constants import Flag, Rcode, RRType
from .message import Message, Question, ResourceRecord
from .name import Name
from .rdata import SOA
from .zone import Zone

__all__ = ["Authority"]


class Authority:
    """Answers queries for the zones it holds (module docstring)."""

    def __init__(self, zones: Iterable[Zone] = ()) -> None:
        self._zones: dict[Name, Zone] = {}
        self.replace(zones)

    def replace(self, zones: Iterable[Zone]) -> None:
        """Swap in a new set of zones atomically (used by reload)."""
        new: dict[Name, Zone] = {}
        for zone in zones:
            if zone.origin in new:
                raise ValueError(f"zone {zone.origin} given twice")
            new[zone.origin] = zone
        self._zones = new

    @property
    def zones(self) -> list[Zone]:
        return list(self._zones.values())

    def find_zone(self, name: Name, rrclass: int) -> Zone | None:
        """The zone with the longest origin at or above ``name``."""
        for candidate in name.ancestors(Name()):
            zone = self._zones.get(candidate)
            if zone is not None and zone.rrclass == rrclass:
                return zone
        return None

    def answer(self, query: Message) -> Message:
        """The response to a well-formed single-question query.

        REFUSED when no zone holds the name: an authoritative-only server
        must not invent answers for data it does not own.
        """
        response = query.make_response()
        question = query.question
        zone = self.find_zone(question.name, question.rrclass)
        if zone is None:
            response.rcode = Rcode.REFUSED
            return response
        response.flags |= Flag.AA
        _Lookup(zone, response).run(question)
        return response


class _Lookup:
    """One query's walk through a zone, filling in ``response``."""

    def __init__(self, zone: Zone, response: Message) -> None:
        self.zone = zone
        self.response = response

    def run(self, question: Question) -> None:
        qname, qtype = question.name, question.rrtype
        node = self.zone.node(qname)
        if node is None:
            if self.zone.name_exists(qname):
                self.negative(Rcode.NOERROR)
            else:
                self.negative(Rcode.NXDOMAIN)
            return
        if qtype == RRType.ANY:
            for each in node.values():
                self.response.answer += each.records()
            return
        rrset = node.get(qtype)
        if rrset is None:
            self.negative(Rcode.NOERROR)
            return
        self.response.answer += rrset.records()

    def negative(self, rcode: int) -> None:
        """NXDOMAIN or NODATA: the SOA tells resolvers how long to cache."""
        self.response.rcode = rcode
        soa = self.zone.soa
        rdata = soa.rdatas[0]
        ttl = min(soa.ttl, rdata.minimum) if isinstance(rdata, SOA) else soa.ttl
        self.response.authority.append(
            ResourceRecord(soa.name, RRType.SOA, soa.rrclass, ttl, rdata)
        )
