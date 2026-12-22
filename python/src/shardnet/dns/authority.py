# SPDX-License-Identifier: Apache-2.0
"""Authoritative answers from a set of zones.

:class:`Authority` picks the zone with the longest origin that contains
the query name and runs the RFC 1034 section 4.3.2 algorithm against
it. It is pure computation on :class:`Message` objects; transports,
size limits and malformed input are the server's business.

Wildcards follow RFC 4592: a ``*`` label answers for names that do not
exist, but only directly below the closest existing ancestor, and the
synthesized records take the query name as owner.

CNAMEs are followed within the zone, so one response carries the whole
chain when this server can supply it (RFC 1034 section 3.6.2). The rcode
then describes the last name in the chain (RFC 6604).

Answers of NS, MX and SRV records come with the in-zone addresses of
the hosts they name, saving the client a round trip.

Below a zone cut the server is not authoritative: it returns a referral
(the child's NS records plus glue, without AA) instead of an answer.

Negative answers carry the zone's SOA in the authority section with
TTL ``min(SOA TTL, SOA MINIMUM)``, which is how resolvers learn how long
they may cache the negative result (RFC 2308 section 3).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from .constants import Flag, Rcode, RRType
from .message import Message, Question, ResourceRecord
from .name import Name
from .rdata import CNAME, MX, NS, SOA, SRV, Rdata
from .zone import RRset, Zone

__all__ = ["MAX_CNAME_CHAIN", "Authority"]

MAX_CNAME_CHAIN = 16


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

    async def resolve(self, query: Message) -> Message:
        """:class:`~.server.QueryHandler` entry point."""
        return self.answer(query)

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
        _Lookup(self, zone, response).run(question)
        return response


def _additional_target(rdata: Rdata) -> Name | None:
    """The host name whose addresses make a useful additional section."""
    if isinstance(rdata, NS):
        return rdata.target
    if isinstance(rdata, MX):
        return rdata.exchange
    if isinstance(rdata, SRV):
        return rdata.target
    return None


class _Lookup:
    """One query's walk through a zone, filling in ``response``."""

    def __init__(self, authority: Authority, zone: Zone, response: Message) -> None:
        self.authority = authority
        self.zone = zone
        self.response = response

    def run(self, question: Question) -> None:
        qname, qtype = question.name, question.rrtype
        visited: set[Name] = set()
        while True:
            cut = self.zone.find_cut(qname)
            # DS lives on the parent side of the cut, so it is answered here.
            if cut is not None and not (qtype == RRType.DS and cut.name == qname):
                self.referral(cut)
                return
            node = self.zone.node(qname)
            if node is None:
                if self.zone.name_exists(qname):
                    self.negative(Rcode.NOERROR)  # empty non-terminal
                    return
                wildcard = self.source_of_synthesis(qname)
                if wildcard is None:
                    self.negative(Rcode.NXDOMAIN)
                    return
                node = self.zone.node(wildcard)
                if node is None:
                    self.negative(Rcode.NOERROR)  # the wildcard is itself an ENT
                    return
            target = self.answer_node(node, qname, qtype)
            if target is None:
                return
            # Follow the CNAME only while it stays in this zone, and stop at
            # a loop or an absurdly long chain: the client sees the CNAMEs
            # gathered so far and can resolve the rest itself.
            visited.add(qname)
            if target in visited or len(visited) >= MAX_CNAME_CHAIN:
                return
            if self.authority.find_zone(target, self.zone.rrclass) is not self.zone:
                return
            qname = target

    def source_of_synthesis(self, qname: Name) -> Name | None:
        """The wildcard that may answer for the missing name ``qname``.

        RFC 4592: find the closest encloser, the longest existing ancestor
        (empty non-terminals count), and look for ``*`` directly below it.
        A wildcard further up never applies, so an existing name, even an
        empty one, shields everything beneath it.
        """
        for ancestor in qname.parent().ancestors(self.zone.origin):
            if self.zone.name_exists(ancestor):
                wildcard = ancestor.prepend(b"*")
                return wildcard if self.zone.name_exists(wildcard) else None
        return None

    def answer_node(
        self, node: Mapping[int, RRset], owner: Name, qtype: int
    ) -> Name | None:
        """Answer from one node; return a CNAME target still to follow."""
        if qtype == RRType.ANY:
            for each in node.values():
                self.response.answer += each.records(owner)
            return None
        rrset = node.get(qtype)
        if rrset is not None:
            self.response.answer += rrset.records(owner)
            for rdata in rrset.rdatas:
                target = _additional_target(rdata)
                if target is not None:
                    self.add_addresses(target)
            return None
        cname = node.get(RRType.CNAME)
        if cname is not None:
            self.response.answer += cname.records(owner)
            rdata = cname.rdatas[0]
            return rdata.target if isinstance(rdata, CNAME) else None
        self.negative(Rcode.NOERROR)
        return None

    def referral(self, cut: RRset) -> None:
        """Point the client at the child zone's servers.

        A referral is not an authoritative answer, so AA is cleared unless
        a CNAME chain from this zone led here. Glue (addresses of name
        servers inside this zone) goes in the additional section, because
        without it a resolver could not reach servers named inside the
        child zone at all.
        """
        if not self.response.answer:
            self.response.flags &= ~Flag.AA
        self.response.authority += cut.records()
        for rdata in cut.rdatas:
            if isinstance(rdata, NS):
                self.add_addresses(rdata.target)

    def add_addresses(self, target: Name) -> None:
        """A and AAAA records this zone holds for ``target``, if any."""
        if not target.is_subdomain(self.zone.origin):
            return
        present = {(rr.name, rr.rrtype) for rr in self.response.additional}
        for rrtype in (RRType.A, RRType.AAAA):
            rrset = self.zone.get(target, rrtype)
            if rrset is not None and (target, rrtype) not in present:
                self.response.additional += rrset.records()

    def negative(self, rcode: int) -> None:
        """NXDOMAIN or NODATA: the SOA tells resolvers how long to cache."""
        self.response.rcode = rcode
        soa = self.zone.soa
        rdata = soa.rdatas[0]
        ttl = min(soa.ttl, rdata.minimum) if isinstance(rdata, SOA) else soa.ttl
        self.response.authority.append(
            ResourceRecord(soa.name, RRType.SOA, soa.rrclass, ttl, rdata)
        )
